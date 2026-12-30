"""Unit and end-to-end tests for WhoScored Safe Auto-Deliver guardrails."""

from __future__ import annotations

import importlib.util
import json
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
GUARD_PATH = REPO_ROOT / "deploy" / "whoscored" / "safe_auto_deliver_guard.py"
AUTO_PATH = REPO_ROOT / "deploy" / "whoscored" / "auto_deliver.sh"
NOW = 1793241000
DAY = "20261029"


def _load_guard():
    spec = importlib.util.spec_from_file_location("whoscored_safe_auto_deliver_guard", GUARD_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["whoscored_safe_auto_deliver_guard"] = mod
    spec.loader.exec_module(mod)
    return mod


guard = _load_guard()


@pytest.mark.unit
def test_no_whoscored_changes_returns_no_source_changes():
    res = guard.classify_diff(
        ["scrapers/espn/parsers.py", "docs/operations/whoscored.md"],
        "",
    )
    assert res.verdict == "NO_SOURCE_CHANGES"
    assert res.source_paths == []
    assert res.owner_reasons == []


@pytest.mark.unit
def test_wave1_history_speedup_files_classify_as_auto_safe():
    diff_text = (
        "diff --git a/scrapers/whoscored/history.py b/scrapers/whoscored/history.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+def run_chunk(prefer=None):\n"
        "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+    rows = con.execute('SELECT member_hash FROM proxy_health WHERE bad_until > ?')\n"
        "diff --git a/scrapers/whoscored/transport.py b/scrapers/whoscored/transport.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+    return rotated\n"
        "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+    in_filters = {'_scope_batch_id': list(visible_batches)}\n"
        "diff --git a/dags/scripts/run_whoscored_scraper.py b/dags/scripts/run_whoscored_scraper.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+    prefer = lambda key: share(key, count) == index\n"
        "diff --git a/tests/unit/scrapers/test_whoscored_history_workers.py "
        "b/tests/unit/scrapers/test_whoscored_history_workers.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+PARSER_VERSION = 'mentioned-in-test-only'\n"
    )
    res = guard.classify_diff(
        [
            "scrapers/whoscored/history.py",
            "scrapers/whoscored/history_state.py",
            "scrapers/whoscored/transport.py",
            "scrapers/whoscored/repository.py",
            "dags/scripts/run_whoscored_scraper.py",
            "tests/unit/scrapers/test_whoscored_history_workers.py",
            "deploy/whoscored/README.md",
        ],
        diff_text,
    )
    assert res.verdict == "AUTO_SAFE"
    assert res.owner_reasons == []


@pytest.mark.unit
def test_local_sqlite_state_and_truncate_comment_do_not_false_positive():
    diff_text = (
        "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
        "@@ -1,1 +1,3 @@\n"
        '+    con.execute("CREATE TABLE IF NOT EXISTS runtime_kv (key TEXT PRIMARY KEY)")\n'
        '+    con.execute("DELETE FROM runtime_kv WHERE expires_at <= ?")\n'
        "diff --git a/scrapers/whoscored/service.py b/scrapers/whoscored/service.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+    # truncate log line only\n"
    )
    res = guard.classify_diff(
        ["scrapers/whoscored/history_state.py", "scrapers/whoscored/service.py"],
        diff_text,
    )
    assert res.verdict == "AUTO_SAFE"
    assert res.owner_reasons == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("changed_path", "diff_text", "expected_prefix"),
    [
        ("scrapers/base/pyiceberg_writer.py", "", "shared_core_change:"),
        ("scrapers/utils/proxy_manager.py", "", "shared_core_change:"),
        ("dags/utils/maintenance_tasks.py", "", "shared_core_change:"),
        ("deploy/shared_writer/release.py", "", "shared_core_change:"),
        ("configs/medallion/whoscored_silver/core.yaml", "", "shared_core_change:"),
        ("scrapers/__init__.py", "", "shared_core_change:"),
        ("scrapers/whoscored/runtime_limits.py", "", "budget_or_rate_policy_change:"),
        ("scrapers/whoscored/trino_budget.py", "", "budget_or_rate_policy_change:"),
        ("scrapers/whoscored/profile_policy.py", "", "budget_or_rate_policy_change:"),
        ("deploy/whoscored/airflow.compose.yaml", "", "deploy_recipe_or_env_change:"),
        ("deploy/whoscored/auto_deliver.sh", "", "deploy_recipe_or_env_change:"),
        ("deploy/whoscored/safe_auto_deliver_guard.py", "", "deploy_recipe_or_env_change:"),
        (
            "scrapers/whoscored/parsers.py",
            (
                "diff --git a/scrapers/whoscored/parsers.py b/scrapers/whoscored/parsers.py\n"
                "@@ -1 +1 @@\n"
                '-PARSER_VERSION = "whoscored-parser-v9"\n'
                '+PARSER_VERSION = "whoscored-parser-v10"\n'
            ),
            "version_or_schema_bump:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                "+SCHEMA_VERSION = 2\n"
            ),
            "version_or_schema_bump:",
        ),
        (
            "dags/dag_ingest_whoscored.py",
            (
                "diff --git a/dags/dag_ingest_whoscored.py b/dags/dag_ingest_whoscored.py\n"
                "@@ -1 +1 @@\n"
                '-SCHEDULE = "0 10,22 * * *"\n'
                '+SCHEDULE = "0 * * * *"\n'
            ),
            "dag_schedule_or_pool_change:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                '+sql = "DELETE FROM iceberg.bronze.whoscored_events"\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                '+sql = "CREATE OR REPLACE VIEW iceberg.bronze.whoscored_matches_current AS SELECT 1"\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                "+update.add_column('new_col', StringType())\n"
            ),
            "contract_schema_change:",
        ),
        (
            "scrapers/whoscored/parsers.py",
            (
                "diff --git a/scrapers/whoscored/parsers.py b/scrapers/whoscored/parsers.py\n"
                "@@ -1 +1 @@\n"
                '-MATCH_AVAILABILITY_VERSION = "v1"\n'
                '+MATCH_AVAILABILITY_VERSION = "v2"\n'
            ),
            "version_or_schema_bump:",
        ),
        (
            "dags/dag_ingest_whoscored.py",
            (
                "diff --git a/dags/dag_ingest_whoscored.py b/dags/dag_ingest_whoscored.py\n"
                "@@ -1 +1 @@\n"
                '-    pool="ingest_scraper_pool",\n'
                '+    pool="other_pool",\n'
            ),
            "dag_schedule_or_pool_change:",
        ),
        (
            "dags/dag_backfill_whoscored.py",
            (
                "diff --git a/dags/dag_backfill_whoscored.py b/dags/dag_backfill_whoscored.py\n"
                "@@ -1 +1 @@\n"
                "-MAX_WORKERS = 4\n"
                "+MAX_WORKERS = 8\n"
            ),
            "dag_schedule_or_pool_change:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                '+    "new_col": "VARCHAR",\n'
            ),
            "contract_schema_change:",
        ),
        (
            "scrapers/whoscored/repository.py",
            (
                "diff --git a/scrapers/whoscored/repository.py b/scrapers/whoscored/repository.py\n"
                "@@ -1 +1 @@\n"
                "+CATALOG_MANIFEST_COLUMNS: dict[str, str] = {\n"
            ),
            "contract_schema_change:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    con.execute("DELETE FROM iceberg.bronze.whoscored_events")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    manager.execute_query(f"DELETE FROM {table}")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    execute_query("DELETE FROM whoscored_events")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    WhoScoredTrinoManager().execute_query("DELETE FROM runtime_kv")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    con.execute("DROP TABLE runtime_kv")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    con.execute("DELETE FROM scopes.matches")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    con.execute(f"DELETE FROM scopes{suffix}")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/history_state.py",
            (
                "diff --git a/scrapers/whoscored/history_state.py b/scrapers/whoscored/history_state.py\n"
                "@@ -1 +1 @@\n"
                '+    con.execute("DELETE FROM scopes; DROP VIEW v")\n'
            ),
            "destructive_dml_or_ddl:",
        ),
        (
            "scrapers/whoscored/trino.py",
            (
                "diff --git a/scrapers/whoscored/trino.py b/scrapers/whoscored/trino.py\n"
                "@@ -1 +1 @@\n"
                "+MATCH_COLUMNS = {'id': 'BIGINT'}\n"
            ),
            "contract_schema_change:",
        ),
    ],
)
def test_owner_gated_triggers_return_needs_owner(changed_path, diff_text, expected_prefix):
    res = guard.classify_diff([changed_path], diff_text)
    assert res.verdict == "NEEDS_OWNER"
    assert any(r.startswith(expected_prefix) for r in res.owner_reasons)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _executable(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


@pytest.mark.unit
@pytest.mark.skipif(shutil.which("git") is None, reason="git not available")
def test_guard_cli_json_and_exit_codes(tmp_path, capsys):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "master")
    (repo / "scrapers" / "whoscored").mkdir(parents=True)
    (repo / "scrapers" / "whoscored" / "history.py").write_text("x = 1\n", encoding="utf-8")
    (repo / "scrapers" / "whoscored" / "runtime_limits.py").write_text("RPM = 30\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "base")
    base = _git(repo, "rev-parse", "HEAD")

    (repo / "scrapers" / "whoscored" / "history.py").write_text("x = 2\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "safe")
    safe = _git(repo, "rev-parse", "HEAD")

    assert guard.main(["--repo", str(repo), "--prod-sha", base, "--target-sha", safe, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "AUTO_SAFE"

    (repo / "scrapers" / "whoscored" / "runtime_limits.py").write_text("RPM = 60\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "budget")

    assert guard.main(["--repo", str(repo), "--prod-sha", base, "--target-sha", "HEAD", "--json"]) == 10
    payload = json.loads(capsys.readouterr().out)
    assert payload["verdict"] == "NEEDS_OWNER"
    assert any(r.startswith("budget_or_rate_policy_change:") for r in payload["owner_reasons"])

    assert guard.main(["--repo", str(repo), "--prod-sha", "deadbeefdeadbeef", "--target-sha", "HEAD"]) == 2


class _DeliveryStand:
    def __init__(self, tmp: Path):
        self.tmp = tmp
        self.bin = tmp / "bin"
        self.bin.mkdir()
        self.state = tmp / "state"
        self.state.mkdir()
        self.out = tmp / "out"
        self.runtime = tmp / "runtime"
        self.runtime.mkdir()
        self.source = tmp / "source"
        self.source.mkdir()
        self.tree = self.runtime / "src"
        self.dags = self.runtime / "dags"
        self.dags.mkdir()
        self.installed = tmp / "auto-deliver.sh"

        text = AUTO_PATH.read_text(encoding="utf-8")
        path_line = "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
        assert text.count(path_line) == 1
        text = text.replace(path_line, f"export PATH={self.bin}:/usr/bin:/bin")
        _executable(self.installed, text)
        shutil.copy2(GUARD_PATH, tmp / "safe_auto_deliver_guard.py")

        _git(self.source, "init", "-q", "-b", "master")
        files = {
            "deploy/whoscored/auto_deliver.sh": text,
            "deploy/whoscored/safe_auto_deliver_guard.py": GUARD_PATH.read_text(encoding="utf-8"),
            "deploy/whoscored/airflow.compose.yaml": "image: data-platform-airflow:test\n",
            "dags/dag_ingest_whoscored.py": "VERSION = 1\n",
            "dags/dag_backfill_whoscored.py": "VERSION = 1\n",
            "scrapers/whoscored/history.py": "SPEED = 1\n",
        }
        for rel, body in files.items():
            path = self.source / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding="utf-8")
        _git(self.source, "add", ".")
        _git(self.source, "commit", "-qm", "base")
        self.base = _git(self.source, "rev-parse", "HEAD")

        subprocess.run(["git", "clone", "-q", str(self.source), str(self.tree)], check=True)
        _git(self.tree, "checkout", "-q", "--detach", self.base)
        for path in (self.source / "dags").iterdir():
            (self.dags / path.name).write_text(path.read_text(encoding="utf-8"), encoding="utf-8")
        accepted_tmp = self.state / "whoscored-accepted.tmp"
        accepted_tmp.write_text(self.base + "\n", encoding="utf-8")
        accepted_tmp.replace(self.state / "whoscored-accepted")

        self.db = tmp / "metabase.db"
        with sqlite3.connect(self.db) as db:
            db.executescript(
                "create table dag_run (dag_id text, run_id text, state text);"
                "create table task_instance (dag_id text, run_id text, task_id text, state text);"
            )
        self._install_stubs()

    def commit_change(self, rel_path: str, body: str, msg: str = "update") -> str:
        path = self.source / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
        _git(self.source, "add", rel_path)
        _git(self.source, "commit", "-qm", msg)
        sha = _git(self.source, "rev-parse", "HEAD")
        _git(self.tree, "fetch", "-q", "origin")
        return sha

    def _install_stubs(self) -> None:
        _executable(
            self.bin / "docker",
            f"""#!{sys.executable}
from pathlib import Path
import sqlite3
import sys
root = Path({str(self.tmp)!r})
a = sys.argv[1:]
sql = a[-1]
if a[0] == 'image' or (a[0] == 'inspect' and a[2] == '{{{{.Image}}}}'):
    print('image-id')
elif a[0] == 'inspect':
    print('true')
elif a[0] == 'compose':
    (root / 'compose-called').write_text(' '.join(a), encoding='utf-8')
    sys.exit(99)
elif 'psql' in a:
    if 'from dag_run' in sql:
        with sqlite3.connect(root / 'metabase.db') as db:
            print('|'.join(str(x) for x in db.execute(sql).fetchone()))
    elif 'next_dagrun_create_after' in sql:
        print(0)
    elif 'select now()' in sql:
        print('2026-10-29 02:30:00+00')
    elif 'has_import_errors' in sql:
        print(2)
    elif 'import_error' in sql:
        print(0)
    else:
        raise AssertionError(sql)
elif 'python' not in a:
    raise AssertionError(a)
""",
        )
        _executable(
            self.bin / "date",
            f"#!/bin/bash\ncase \"${{@: -1}}\" in\n +%s) echo {NOW} ;;\n +%Y%m%d) echo {DAY} ;;\n *) echo 2026-10-29T02:30:00Z ;;\nesac\n",
        )
        _executable(self.bin / "pgrep", "#!/bin/bash\nexit 1\n")
        _executable(self.bin / "curl", "#!/bin/bash\nexit 99\n")
        _executable(self.bin / "sleep", "#!/bin/bash\nexit 0\n")
        _executable(
            self.bin / "gh",
            f"""#!{sys.executable}
from pathlib import Path
import sys
args_path = Path({str(self.tmp)!r}) / 'gh-last-args.txt'
args_tmp = Path({str(self.tmp)!r}) / 'gh-last-args.txt.tmp'
args_str = ' '.join(sys.argv[1:])
args_tmp.write_text(args_str, encoding='utf-8')
args_tmp.replace(args_path)
if '.git/commits/' in args_str:
    sys.exit(1)
p = Path({str(self.tmp)!r}) / 'gh-response.json'
if not p.exists():
    sys.exit(1)
print(p.read_text(encoding='utf-8'))
""",
        )

    def run(self, *args: str, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
        env = {
            "HOME": str(self.tmp),
            "WHOSCORED_RUNTIME_DIR": str(self.runtime),
            "STATE": str(self.state),
            "OUT": str(self.out),
            "TG_ENV": str(self.tmp / "no-telegram"),
        }
        if extra_env:
            env.update(extra_env)
        return subprocess.run(
            ["bash", str(self.installed), *args],
            capture_output=True,
            text=True,
            timeout=20,
            env=env,
        )


@pytest.mark.unit
def test_auto_deliver_holds_needs_owner_without_latch_or_checkout(tmp_path):
    stand = _DeliveryStand(tmp_path)
    target = stand.commit_change("deploy/whoscored/airflow.compose.yaml", "image: data-platform-airflow:v2\n")
    res = stand.run()
    assert res.returncode == 0, res.stdout + res.stderr
    assert "удержано NEEDS_OWNER" in res.stdout
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base
    assert not (stand.state / "whoscored-inflight").exists()
    assert not (stand.state / f"whoscored-auto-deliver-attempted-{target[:12]}").exists()
    assert not (stand.state / "whoscored-auto-deliver.off").exists()
    assert not (stand.tmp / "compose-called").exists()
    verdict = json.loads((stand.state / "whoscored-needs-owner.json").read_text(encoding="utf-8"))
    assert verdict["verdict"] == "NEEDS_OWNER"


@pytest.mark.unit
def test_auto_deliver_defers_pending_and_blocks_red_github_ci(tmp_path):
    stand = _DeliveryStand(tmp_path)
    target = stand.commit_change("scrapers/whoscored/history.py", "SPEED = 2\n")

    # Pending unit-suite -> defers without touching latch or deploying.
    (tmp_path / "gh-response.json").write_text(
        json.dumps({"check_runs": [{"name": "unit-suite", "status": "in_progress", "conclusion": None}]}),
        encoding="utf-8",
    )
    res_pending = stand.run(extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_pending.returncode == 0, res_pending.stdout + res_pending.stderr
    assert "не готов" in res_pending.stdout
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base
    assert not (stand.state / f"whoscored-auto-deliver-attempted-{target[:12]}").exists()

    # Failed check -> blocks without touching latch; --check exits nonzero.
    (tmp_path / "gh-response.json").write_text(
        json.dumps(
            {
                "check_runs": [
                    {"name": "unit-suite", "status": "completed", "conclusion": "failure"},
                ]
            }
        ),
        encoding="utf-8",
    )
    res_red = stand.run(extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_red.returncode == 0, res_red.stdout + res_red.stderr
    assert "красный" in res_red.stdout
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base
    assert not (stand.state / f"whoscored-auto-deliver-attempted-{target[:12]}").exists()

    res_red_check = stand.run("--check", extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_red_check.returncode == 1
    assert "красный" in res_red_check.stdout

    # Green unit-suite (with nightly still running) -> delivers cleanly.
    (tmp_path / "gh-response.json").write_text(
        json.dumps(
            {
                "check_runs": [
                    {"name": "unit-suite", "status": "completed", "conclusion": "success"},
                    {"name": "nightly-unit-suite", "status": "in_progress", "conclusion": None},
                ]
            }
        ),
        encoding="utf-8",
    )
    res_ok = stand.run(extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_ok.returncode == 0, res_ok.stdout + res_ok.stderr
    assert _git(stand.tree, "rev-parse", "HEAD") == target
    assert "phase=delivered" in (stand.state / "whoscored-inflight").read_text(encoding="utf-8")


@pytest.mark.unit
def test_deploy_to_refuses_forward_compose_recreate(tmp_path):
    import re

    stand = _DeliveryStand(tmp_path)
    target = stand.commit_change("deploy/whoscored/airflow.compose.yaml", "image: data-platform-airflow:v2\n")
    auto_text = AUTO_PATH.read_text(encoding="utf-8")
    deploy_fn = re.search(r"^deploy_to\(\) \{\n.*?^\}\n", auto_text, re.S | re.M)
    assert deploy_fn is not None
    script = f"""
set -u
export HOME={str(tmp_path)!r}
export WHOSCORED_RUNTIME_DIR={str(stand.runtime)!r}
export STATE={str(stand.state)!r}
export OUT={str(stand.out)!r}
export PATH={str(stand.bin)!r}:/usr/bin:/bin
SRC={str(stand.tree)!r}
DAGS_DIR={str(stand.dags)!r}
LOG={str(tmp_path / 'test.log')!r}
DAG_FILES="dag_ingest_whoscored.py dag_backfill_whoscored.py"
AF_COMPOSE=deploy/whoscored/airflow.compose.yaml
GW_COMPOSE=deploy/whoscored/gw.compose.yaml
SCHED=whoscored-airflow-scheduler
COMPOSE_PROJECT=whoscored-airflow
COMPOSE_ENV_FILE=/dev/null
log() {{ echo "$*"; }}
rescue() {{ echo "none"; }}
g() {{ git -C "$SRC" "$@"; }}
{deploy_fn.group(0)}
deploy_to {target!r} {stand.base!r} 0
rc=$?
echo "RC=$rc REASON=$REASON"
"""
    res = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=20)
    assert "RC=1" in res.stdout, res.stdout + res.stderr
    assert "пересоздание контейнера автоматом запрещено" in res.stdout
    assert not (stand.tmp / "compose-called").exists()


@pytest.mark.unit
def test_auto_deliver_ci_rerun_supersedes_failure_and_pagination_defers(tmp_path):
    stand = _DeliveryStand(tmp_path)
    target = stand.commit_change("scrapers/whoscored/history.py", "SPEED = 3\n")

    # First verify truncated page (total_count > len(runs)) defers without deploying.
    (tmp_path / "gh-response.json").write_text(
        json.dumps(
            {
                "total_count": 101,
                "check_runs": [
                    {
                        "id": 20,
                        "name": "unit-suite",
                        "app": {"id": 15368},
                        "status": "completed",
                        "conclusion": "success",
                        "started_at": "2026-12-30T10:05:00Z",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    res_page = stand.run(extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_page.returncode == 0, res_page.stdout + res_page.stderr
    assert "пагинация" in res_page.stdout
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base

    # Now full latest page with superseded failure -> delivers cleanly.
    (tmp_path / "gh-response.json").write_text(
        json.dumps(
            {
                "total_count": 2,
                "check_runs": [
                    {
                        "id": 10,
                        "name": "unit-suite",
                        "app": {"id": 15368},
                        "status": "completed",
                        "conclusion": "failure",
                        "started_at": "2026-12-30T10:00:00Z",
                    },
                    {
                        "id": 20,
                        "name": "unit-suite",
                        "app": {"id": 15368},
                        "status": "completed",
                        "conclusion": "success",
                        "started_at": "2026-12-30T10:05:00Z",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    res_rerun = stand.run(extra_env={"WHOSCORED_GITHUB_REPO": "owner/repo"})
    assert res_rerun.returncode == 0, res_rerun.stdout + res_rerun.stderr
    assert _git(stand.tree, "rev-parse", "HEAD") == target


@pytest.mark.unit
def test_auto_deliver_clears_stale_needs_owner_on_revert_and_fails_closed_without_guard(tmp_path):
    stand = _DeliveryStand(tmp_path)
    stale_file = stand.state / "whoscored-needs-owner.json"
    stale_tmp = stand.state / "whoscored-needs-owner.json.tmp"
    stale_tmp.write_text('{"verdict":"NEEDS_OWNER"}\n', encoding="utf-8")
    stale_tmp.replace(stale_file)

    # No changes between accepted SHA and origin/master -> clears stale needs-owner marker.
    res_clean = stand.run()
    assert res_clean.returncode == 0, res_clean.stdout + res_clean.stderr
    assert not stale_file.exists()

    # Missing guard script -> fail-closed stop without checkout.
    stand.commit_change("scrapers/whoscored/history.py", "SPEED = 9\n")
    res_missing = stand.run(extra_env={"WHOSCORED_SAFE_GUARD": str(tmp_path / "missing_guard.py")})
    assert res_missing.returncode == 1
    assert "не найден" in res_missing.stdout
    assert _git(stand.tree, "rev-parse", "HEAD") == stand.base


@pytest.mark.unit
def test_auto_deliver_parses_github_remote_urls_with_dot_git(tmp_path):
    stand = _DeliveryStand(tmp_path)
    stand.commit_change("scrapers/whoscored/history.py", "SPEED = 4\n")
    (tmp_path / "gh-response.json").write_text(
        json.dumps(
            {
                "total_count": 1,
                "check_runs": [
                    {
                        "id": 1,
                        "name": "unit-suite",
                        "app": {"id": 15368},
                        "status": "completed",
                        "conclusion": "success",
                        "started_at": "2026-12-30T10:00:00Z",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    remote_urls = [
        "https://github.com/sergeykuznetsov1995/data-platform-football.git",
        "https://github.com/sergeykuznetsov1995/data-platform-football.git/",
        "git@github.com:sergeykuznetsov1995/data-platform-football.git",
        "ssh://git@github.com/sergeykuznetsov1995/data-platform-football.git",
        "https://github.com/sergeykuznetsov1995/data-platform-football/",
    ]
    args_file = stand.tmp / "gh-last-args.txt"
    for url in remote_urls:
        args_file.unlink(missing_ok=True)
        _git(stand.tree, "remote", "set-url", "origin", url)
        res = stand.run("--check")
        assert res.returncode == 0, f"{url}: {res.stdout} {res.stderr}"
        assert "проверки пройдены" in res.stdout, f"{url}: {res.stdout}"
        assert "недоступен" not in res.stdout, f"{url}: {res.stdout}"
        last_args = args_file.read_text(encoding="utf-8")
        assert "repos/sergeykuznetsov1995/data-platform-football/commits/" in last_args, (
            f"{url}: {last_args}"
        )
