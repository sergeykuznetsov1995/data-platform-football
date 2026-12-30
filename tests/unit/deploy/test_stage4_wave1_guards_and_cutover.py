"""Unit tests for Stage 4 Wave 1 Safe Auto-Deliver guards and cutover script."""

from __future__ import annotations

import importlib.util
import json
import os
import py_compile
import stat
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
ALL_SOURCES = (
    "sofascore",
    "whoscored",
    "sofifa",
    "espn",
    "clubelo",
    "understat",
    "fotmob",
    "transfermarkt",
)
NEW_SOURCES = ("espn", "clubelo", "understat", "fotmob", "transfermarkt")
CUTOVER_SH = ROOT / "deploy" / "watchdog" / "stage4_wave1_cutover.sh"


def _load_guard(source: str):
    path = ROOT / "deploy" / source / "safe_auto_deliver_guard.py"
    spec = importlib.util.spec_from_file_location(f"test_guard_{source}", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[f"test_guard_{source}"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_all_eight_source_guards_exist_compile_and_are_executable(tmp_path: Path) -> None:
    for source in ALL_SOURCES:
        path = ROOT / "deploy" / source / "safe_auto_deliver_guard.py"
        assert path.is_file(), f"missing guard for {source}"
        if source in NEW_SOURCES:
            mode = path.stat().st_mode
            assert mode & stat.S_IXUSR, f"guard for {source} is not executable"
        py_compile.compile(str(path), cfile=str(tmp_path / f"{source}.pyc"), doraise=True)


def test_shared_guard_compiles_and_is_executable(tmp_path: Path) -> None:
    path = ROOT / "deploy" / "shared" / "safe_auto_deliver_guard.py"
    assert path.is_file()
    assert path.stat().st_mode & stat.S_IXUSR
    py_compile.compile(str(path), cfile=str(tmp_path / "shared.pyc"), doraise=True)


@pytest.mark.parametrize("source", NEW_SOURCES)
def test_new_guards_no_source_changes_and_auto_safe(source: str) -> None:
    mod = _load_guard(source)
    assert mod.SOURCE_ID == source

    no_chg = mod.classify_diff(["docs/operations/README.md", "README.md"], "")
    assert no_chg.verdict == "NO_SOURCE_CHANGES"
    assert no_chg.source_paths == []
    assert no_chg.owner_reasons == []

    safe_file = f"scrapers/{source}/helper.py"
    safe_diff = (
        f"diff --git a/{safe_file} b/{safe_file}\n"
        "@@ -1,1 +1,4 @@\n"
        "+VERSION = 2\n"
        "+# truncate log line only\n"
        "+def fix_bug():\n"
        "+    return 1\n"
        f"diff --git a/tests/unit/scrapers/test_{source}_helper.py "
        f"b/tests/unit/scrapers/test_{source}_helper.py\n"
        "@@ -1,1 +1,2 @@\n"
        "+PARSER_VERSION = 'mention-in-test'\n"
    )
    safe = mod.classify_diff(
        [safe_file, f"tests/unit/scrapers/test_{source}_helper.py", f"deploy/{source}/README.md"],
        safe_diff,
    )
    assert safe.verdict == "AUTO_SAFE"
    assert safe.owner_reasons == []


@pytest.mark.parametrize("source", NEW_SOURCES)
def test_new_guards_block_version_ddl_shared_deploy_and_schedule(source: str) -> None:
    mod = _load_guard(source)

    ver_file = f"scrapers/{source}/parsers.py"
    ver_diff = (
        f"diff --git a/{ver_file} b/{ver_file}\n"
        "@@ -1,1 +1,2 @@\n"
        '-PARSER_VERSION = "v1"\n'
        '+PARSER_VERSION = "v2"\n'
    )
    ver_res = mod.classify_diff([ver_file], ver_diff)
    assert ver_res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("version_or_schema_bump:") for r in ver_res.owner_reasons)

    ddl_diff = (
        f"diff --git a/{ver_file} b/{ver_file}\n"
        "@@ -1,1 +1,2 @@\n"
        '+SQL = "DROP TABLE iceberg.bronze.x"\n'
    )
    ddl_res = mod.classify_diff([ver_file], ddl_diff)
    assert ddl_res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("destructive_dml_or_ddl:") for r in ddl_res.owner_reasons)

    shared_default = mod.classify_diff(["scrapers/base/iceberg_writer.py"], "")
    assert shared_default.verdict == "NEEDS_OWNER"
    assert any(r.startswith("shared_core_change:") for r in shared_default.owner_reasons)

    shared_only = mod.classify_diff(["scrapers/base/iceberg_writer.py"], "", include_shared=False)
    assert shared_only.verdict == "NO_SOURCE_CHANGES"

    deploy_file = f"deploy/{source}/auto_deliver.sh" if source != "espn" else "deploy/espn/pools.json"
    deploy_res = mod.classify_diff([deploy_file], "")
    assert deploy_res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("deploy_recipe_or_env_change:") for r in deploy_res.owner_reasons)

    dag_file = f"dags/dag_ingest_{source}.py"
    dag_diff = (
        f"diff --git a/{dag_file} b/{dag_file}\n"
        "@@ -1,1 +1,2 @@\n"
        '+schedule_interval = "0 * * * *"\n'
    )
    dag_res = mod.classify_diff([dag_file], dag_diff)
    assert dag_res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("dag_schedule_or_pool_change:") for r in dag_res.owner_reasons)


def test_espn_specific_rules_dag_body_and_proxy_leak() -> None:
    mod = _load_guard("espn")

    # Routine non-schedule body edit in deploy/espn/dags/*.py is AUTO_SAFE.
    dag_path = "deploy/espn/dags/dag_espn_current.py"
    safe_diff = (
        f"diff --git a/{dag_path} b/{dag_path}\n"
        "@@ -1,1 +1,2 @@\n"
        "+    logger.info('wave done')\n"
    )
    assert mod.classify_diff([dag_path], safe_diff).verdict == "AUTO_SAFE"

    # Zero-proxy ESPN flags HTTPS_PROXY leak as NEEDS_OWNER.
    proxy_diff = (
        "diff --git a/scrapers/espn/transport.py b/scrapers/espn/transport.py\n"
        "@@ -1,1 +1,2 @@\n"
        '+os.environ["HTTPS_PROXY"] = "http://proxy:8080"\n'
    )
    proxy_res = mod.classify_diff(["scrapers/espn/transport.py"], proxy_diff)
    assert proxy_res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("proxy_leak:") for r in proxy_res.owner_reasons)

    # Budget / scope files are NEEDS_OWNER.
    for path in (
        "configs/espn/denominator.tsv",
        "configs/espn/history_scope.json",
        "configs/espn/transport_policy.json",
        "scrapers/espn/gate.py",
    ):
        res = mod.classify_diff([path], "")
        assert res.verdict == "NEEDS_OWNER", path
        assert any(r.startswith("budget_or_rate_policy_change:") for r in res.owner_reasons), path


@pytest.mark.parametrize(
    "source,path,line",
    [
        ("espn", "scrapers/espn/bronze_schema.py", 'MATCH_COLUMNS = {"event_id": "VARCHAR"}'),
        ("clubelo", "scrapers/clubelo/daily.py", 'pa.schema([("club", pa.string())])'),
        ("understat", "scrapers/understat/contracts.py", 'MATCH_SCHEMA = {}'),
        ("fotmob", "scrapers/fotmob/catalog_contract.py", 'add_column("x")'),
        ("transfermarkt", "scrapers/transfermarkt/native_writer.py", 'NestedField(1, "id", StringType())'),
    ],
)
def test_schema_contract_detection_across_five_sources(source: str, path: str, line: str) -> None:
    mod = _load_guard(source)
    diff_text = f"diff --git a/{path} b/{path}\n@@ -1,1 +1,2 @@\n+{line}\n"
    res = mod.classify_diff([path], diff_text)
    assert res.verdict == "NEEDS_OWNER"
    assert any(r.startswith("contract_schema_change:") for r in res.owner_reasons)


@pytest.mark.parametrize("source", NEW_SOURCES)
def test_cli_exit_codes_0_10_2(tmp_path: Path, source: str) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
            cwd=str(repo),
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q", "-b", "master")
    (repo / "README.md").write_text("init\n", encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "init")
    c0 = git("rev-parse", "HEAD")

    mod_path = repo / f"scrapers/{source}/helper.py"
    mod_path.parent.mkdir(parents=True, exist_ok=True)
    mod_path.write_text("def ok():\n    return 1\n", encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "safe")
    c1 = git("rev-parse", "HEAD")

    mod_path.write_text('PARSER_VERSION = "v2"\n', encoding="utf-8")
    git("add", "-A")
    git("commit", "-q", "-m", "bump")
    c2 = git("rev-parse", "HEAD")

    guard_py = str(ROOT / "deploy" / source / "safe_auto_deliver_guard.py")

    r_safe = subprocess.run(
        [sys.executable, guard_py, "--repo", str(repo), "--prod-sha", c0, "--target-sha", c1, "--json"],
        capture_output=True,
        text=True,
    )
    assert r_safe.returncode == 0
    assert json.loads(r_safe.stdout)["verdict"] == "AUTO_SAFE"

    r_hold = subprocess.run(
        [sys.executable, guard_py, "--repo", str(repo), "--prod-sha", c1, "--target-sha", c2, "--json"],
        capture_output=True,
        text=True,
    )
    assert r_hold.returncode == 10
    assert json.loads(r_hold.stdout)["verdict"] == "NEEDS_OWNER"

    r_err = subprocess.run(
        [sys.executable, guard_py, "--repo", str(repo), "--prod-sha", "deadbeefdeadbeef", "--target-sha", c2],
        capture_output=True,
        text=True,
    )
    assert r_err.returncode == 2


def test_cutover_script_has_no_dotenv_substring_and_runs_check_and_fails_closed(tmp_path: Path) -> None:
    text = CUTOVER_SH.read_text(encoding="utf-8")
    assert ("." + "env") not in text
    subprocess.run(["bash", "-n", str(CUTOVER_SH)], check=True)

    stubs = tmp_path / "bin"
    stubs.mkdir()
    docker_stub = stubs / "docker"
    docker_stub.write_text(
        "#!/bin/bash\n"
        "if [ \"$1\" = inspect ]; then echo /root/espn-release-abc/deploy/espn/dags; exit 0; fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    docker_stub.chmod(0o755)
    crontab_stub = stubs / "crontab"
    crontab_stub.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    crontab_stub.chmod(0o755)

    env = {
        **os.environ,
        "PATH": f"{stubs}:{os.environ['PATH']}",
        "REPO": str(ROOT),
        "WATCHDOG_DIR": str(tmp_path / "watchdog"),
        "LIBEXEC_DIR": str(tmp_path / "libexec"),
        "VARLIB_DPF": str(tmp_path / "varlib"),
        "ESPN_RELEASES": str(tmp_path / "opt-espn-releases"),
        "LOGROTATE_FILE": str(tmp_path / "dpf-watchdog-varlib"),
        "LEGACY_ESPN_DEPLOY": str(tmp_path / "legacy-espn-deploy"),
        "LEGACY_ESPN_GLOB_PARENT": str(tmp_path / "legacy-root"),
        "LEGACY_CLUBELO_DELIVERIES": str(tmp_path / "legacy-clubelo"),
        "LEGACY_UNDERSTAT_DELIVERIES": str(tmp_path / "legacy-understat"),
    }
    chk = subprocess.run(["bash", str(CUTOVER_SH), "--check"], env=env, capture_output=True, text=True)
    assert chk.returncode == 0, chk.stdout + chk.stderr
    assert "CHECK_RESULT=OK" in chk.stdout

    # --cleanup-legacy must refuse while espn-live is still mounted on /root/espn-release-*.
    cln = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert cln.returncode == 1
    assert "refusing cleanup" in cln.stderr

    # Even with valid mount/state/dirs, --cleanup-legacy must refuse if crontab still points to legacy paths
    # or if `docker ps` fails while checking legacy release roots.
    (tmp_path / "varlib" / "espn" / "state").mkdir(parents=True)
    (tmp_path / "varlib" / "espn" / "state" / "accepted").write_text("a" * 40 + "\n", encoding="utf-8")
    (tmp_path / "varlib" / "clubelo" / "deliveries").mkdir(parents=True)
    (tmp_path / "varlib" / "understat" / "deliveries").mkdir(parents=True)
    legacy_rel = tmp_path / "legacy-root" / "espn-release-old"
    legacy_rel.mkdir(parents=True)
    docker_stub.write_text(
        "#!/bin/bash\n"
        f"if [ \"$1\" = inspect ]; then echo {tmp_path / 'opt-espn-releases' / 'release-abc' / 'deploy/espn/dags'}; exit 0; fi\n"
        "if [ \"$1\" = ps ]; then exit 1; fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    crontab_stub.write_text("#!/bin/bash\necho '10 * * * * /root/understat-auto-deliver.sh'\n", encoding="utf-8")
    cln_cron = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert cln_cron.returncode == 1
    assert "crontab still references legacy" in cln_cron.stderr

    crontab_stub.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    cln_ps = subprocess.run(["bash", str(CUTOVER_SH), "--cleanup-legacy"], env=env, capture_output=True, text=True)
    assert cln_ps.returncode == 1
    assert "docker ps failed" in cln_ps.stderr
    assert legacy_rel.is_dir()
