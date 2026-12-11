"""Unit tests for scripts/audit_scraper_guardrails.py."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from scripts import audit_scraper_guardrails as guardrails


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


class TestGuardrailRules:
    def test_unbounded_gzip_flagged_and_safe_helper_passes(self, tmp_path: Path) -> None:
        bad = _write(
            tmp_path / "scrapers" / "demo" / "parser.py",
            "import gzip\ndef parse(blob: bytes) -> bytes:\n    return gzip.decompress(blob)\n",
        )
        assert guardrails.main(["--files", str(bad), "--check"]) == 1

        good = _write(
            tmp_path / "scrapers" / "demo" / "parser_good.py",
            (
                "from scrapers.base.safe_raw import safe_gzip_decompress\n"
                "def parse(blob: bytes) -> bytes:\n"
                "    return safe_gzip_decompress(blob)\n"
            ),
        )
        assert guardrails.main(["--files", str(good), "--check"]) == 0

    def test_unclosed_resource_flagged_and_exemptions_pass(self, tmp_path: Path) -> None:
        bad = _write(
            tmp_path / "scrapers" / "demo" / "client.py",
            (
                "import requests\n"
                "from trino import dbapi\n"
                "def run() -> None:\n"
                "    s = requests.Session()\n"
                "    conn = dbapi.connect(host='localhost')\n"
            ),
        )
        findings = guardrails.analyze_source(bad, bad.read_text(encoding="utf-8"))
        assert [f.rule for f in findings] == [
            guardrails.RULE_UNCLOSED_RESOURCE,
            guardrails.RULE_UNCLOSED_RESOURCE,
        ]
        assert guardrails.main(["--files", str(bad), "--check"]) == 1

        good = _write(
            tmp_path / "scrapers" / "demo" / "client_good.py",
            (
                "import requests\n"
                "import trino.dbapi\n"
                "from scrapers.base.resource_guards import managed_resource\n"
                "class Api:\n"
                "    def __init__(self) -> None:\n"
                "        self.session = requests.Session()\n"
                "def make_session():\n"
                "    return requests.Session()\n"
                "def run_with() -> None:\n"
                "    with trino.dbapi.connect(host='localhost') as conn:\n"
                "        pass\n"
                "def run_finally() -> None:\n"
                "    conn = trino.dbapi.connect(host='localhost')\n"
                "    try:\n"
                "        pass\n"
                "    finally:\n"
                "        conn.close()\n"
                "def run_managed() -> None:\n"
                "    with managed_resource(requests.Session()):\n"
                "        pass\n"
                "def outer_factory():\n"
                "    def inner_factory():\n"
                "        conn = trino.dbapi.connect(host='localhost')\n"
                "        return tuple([conn])\n"
                "    return inner_factory\n"
                "def wrapped_return():\n"
                "    return tuple([trino.dbapi.connect(host='localhost')])\n"
            ),
        )
        assert guardrails.main(["--files", str(good), "--check"]) == 0

    def test_nested_function_violation_is_not_duplicated(self, tmp_path: Path) -> None:
        nested = _write(
            tmp_path / "scrapers" / "demo" / "nested_bad.py",
            (
                "import requests\n"
                "def outer() -> None:\n"
                "    def inner() -> None:\n"
                "        s = requests.Session()\n"
                "    inner()\n"
            ),
        )
        findings = guardrails.analyze_source(nested, nested.read_text(encoding="utf-8"))
        assert len(findings) == 1
        assert findings[0].line == 4

    def test_non_atomic_state_write_flagged_and_atomic_passes(self, tmp_path: Path) -> None:
        bad = _write(
            tmp_path / "scrapers" / "demo" / "checkpoint.py",
            (
                "from pathlib import Path\n"
                "def save(p: Path) -> None:\n"
                "    p.write_text('ok', encoding='utf-8')\n"
                "def save_open(path: str) -> None:\n"
                "    with open(path, 'w', encoding='utf-8') as f:\n"
                "        f.write('ok')\n"
            ),
        )
        findings = guardrails.analyze_source(bad, bad.read_text(encoding="utf-8"))
        assert [f.rule for f in findings] == [
            guardrails.RULE_NON_ATOMIC_STATE_WRITE,
            guardrails.RULE_NON_ATOMIC_STATE_WRITE,
        ]
        assert guardrails.main(["--files", str(bad), "--check"]) == 1

        good = _write(
            tmp_path / "scrapers" / "demo" / "state_good.py",
            (
                "from pathlib import Path\n"
                "from scrapers.base.atomic_state import atomic_write_json\n"
                "def save(p: Path) -> None:\n"
                "    atomic_write_json(p, {'ok': True})\n"
            ),
        )
        assert guardrails.main(["--files", str(good), "--check"]) == 0

    def test_unsafe_bash_template_flagged_and_env_passes(self, tmp_path: Path) -> None:
        bad = _write(
            tmp_path / "dags" / "dag_demo.py",
            (
                "from airflow.operators.bash import BashOperator\n"
                "t = BashOperator(\n"
                "    task_id='run',\n"
                "    bash_command='python run.py --date {{ ds }}',\n"
                ")\n"
            ),
        )
        findings = guardrails.analyze_source(bad, bad.read_text(encoding="utf-8"))
        assert [f.rule for f in findings] == [guardrails.RULE_UNSAFE_BASH_TEMPLATE]
        assert guardrails.main(["--files", str(bad), "--check"]) == 1

        good = _write(
            tmp_path / "dags" / "dag_demo_good.py",
            (
                "from airflow.operators.bash import BashOperator\n"
                "from scrapers.base.dag_env import safe_dag_env\n"
                "t = BashOperator(\n"
                "    task_id='run',\n"
                "    bash_command='python run.py --date \"$RUN_DATE\"',\n"
                "    env=safe_dag_env({'RUN_DATE': '{{ ds }}'}),\n"
                ")\n"
            ),
        )
        assert guardrails.main(["--files", str(good), "--check"]) == 0

    def test_raw_path_traversal_flagged_and_safe_join_passes(self, tmp_path: Path) -> None:
        bad = _write(
            tmp_path / "scrapers" / "demo" / "raw_store.py",
            (
                "import os\n"
                "from pathlib import Path\n"
                "def path_for(root: Path, match_id: str) -> Path:\n"
                "    return root.resolve() / match_id\n"
                "def path_join(root: str, key: str) -> str:\n"
                "    return os.path.join(root, key)\n"
            ),
        )
        findings = guardrails.analyze_source(bad, bad.read_text(encoding="utf-8"))
        assert [f.rule for f in findings] == [
            guardrails.RULE_RAW_PATH_TRAVERSAL,
            guardrails.RULE_RAW_PATH_TRAVERSAL,
        ]
        assert guardrails.main(["--files", str(bad), "--check"]) == 1

        good = _write(
            tmp_path / "scrapers" / "demo" / "raw_store_good.py",
            (
                "from pathlib import Path\n"
                "from scrapers.base.safe_raw import safe_join_under\n"
                "def fixed_file(root: Path) -> Path:\n"
                "    return root / 'manifest.json'\n"
                "def path_for(root: Path, match_id: str) -> Path:\n"
                "    return safe_join_under(root, match_id)\n"
                "def ratio(bytes_seen: int, chunk_count: int) -> float:\n"
                "    return bytes_seen / chunk_count\n"
            ),
        )
        assert guardrails.main(["--files", str(good), "--check"]) == 0

    def test_inline_disable_suppresses_only_named_rule(self, tmp_path: Path) -> None:
        src = _write(
            tmp_path / "scrapers" / "demo" / "suppressed.py",
            (
                "import gzip\n"
                "import requests\n"
                "def f(b: bytes) -> bytes:\n"
                "    s = requests.Session()\n"
                "    return gzip.decompress(b)  # guardrail: disable=UNBOUNDED_GZIP\n"
            ),
        )
        findings = guardrails.analyze_source(src, src.read_text(encoding="utf-8"))
        assert [f.rule for f in findings] == [guardrails.RULE_UNCLOSED_RESOURCE]


class TestGitDiffRatchet:
    def test_ratchet_ignores_legacy_violations_and_flags_only_new_lines(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        _git(repo, "init")
        _git(repo, "config", "user.email", "ci@example.com")
        _git(repo, "config", "user.name", "CI")

        legacy = _write(
            repo / "scrapers" / "demo" / "worker.py",
            "import gzip\ndef old(b: bytes) -> bytes:\n    return gzip.decompress(b)\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "legacy baseline")
        base = _git(repo, "rev-parse", "HEAD")

        # Commit 2: add a clean helper to the same legacy file -> ratchet MUST pass.
        _write(
            legacy,
            (
                "import gzip\n"
                "def old(b: bytes) -> bytes:\n"
                "    return gzip.decompress(b)\n"
                "def clean() -> int:\n"
                "    return 42\n"
            ),
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "clean addition")

        rc_clean = guardrails.main(
            ["--repo-root", str(repo), "--base", base, "--head", "HEAD", "--check", "--json"]
        )
        assert rc_clean == 0
        out_clean = json.loads(capsys.readouterr().out)
        assert out_clean["findings"] == []

        # Commit 3: introduce a multi-line BashOperator violation in dags/ -> ratchet MUST fail.
        _write(
            repo / "dags" / "dag_new.py",
            (
                "from airflow.operators.bash import BashOperator\n"
                "task = BashOperator(\n"
                "    task_id='ingest',\n"
                "    bash_command='echo {{ ds }}',\n"
                ")\n"
            ),
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "new violation")

        rc_fail = guardrails.main(
            ["--repo-root", str(repo), "--base", base, "--head", "HEAD", "--check", "--json"]
        )
        assert rc_fail == 1
        out_fail = json.loads(capsys.readouterr().out)
        assert [item["rule"] for item in out_fail["findings"]] == [
            guardrails.RULE_UNSAFE_BASH_TEMPLATE
        ]

        # All-zero initial push SHA must exit 0 safely.
        rc_zero = guardrails.main(
            [
                "--repo-root",
                str(repo),
                "--base",
                "0" * 40,
                "--head",
                "HEAD",
                "--check",
            ]
        )
        assert rc_zero == 0

    def test_wave4_blind_spots_caught_and_false_positives_cleared(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # 1. str.replace() must NOT disable NON_ATOMIC_STATE_WRITE, and Path.open('w') must be caught.
        bad_state = _write(
            tmp_path / "scrapers" / "demo" / "state_bad.py",
            (
                "from pathlib import Path\n"
                "def save_state(state_path: Path, text: str) -> None:\n"
                "    cleaned = text.replace('a', 'b')\n"
                "    with state_path.open('w', encoding='utf-8') as fh:\n"
                "        fh.write(cleaned)\n"
            ),
        )
        state_findings = guardrails.analyze_source(bad_state, bad_state.read_text(encoding="utf-8"))
        assert [f.rule for f in state_findings] == [guardrails.RULE_NON_ATOMIC_STATE_WRITE]

        # Real Path.replace / os.replace and fcntl.flock .lock opens must pass cleanly.
        good_state = _write(
            tmp_path / "deploy" / "demo" / "state_lock_good.py",
            (
                "import fcntl\n"
                "import os\n"
                "from pathlib import Path\n"
                "def save_with_path_replace(state_path: Path) -> None:\n"
                "    tmp_path = state_path.with_suffix('.tmp')\n"
                "    tmp_path.write_text('ok', encoding='utf-8')\n"
                "    tmp_path.replace(state_path)\n"
                "def acquire_flock(state_dir: Path) -> None:\n"
                "    with open(state_dir / 'lock', 'w') as lock:\n"
                "        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            ),
        )
        assert guardrails.analyze_source(good_state, good_state.read_text(encoding="utf-8")) == []

        # 2. BashOperator .format(...) and intermediate variable assignments must be caught.
        bad_dag = _write(
            tmp_path / "dags" / "dag_format_bad.py",
            (
                "from airflow.operators.bash import BashOperator\n"
                "CMD = 'python run.py --ds {{ ds }}'\n"
                "t1 = BashOperator(\n"
                "    task_id='via_format',\n"
                "    bash_command='python run.py --lanes {lanes}'.format(lanes='{{ params.lanes }}'),\n"
                ")\n"
                "t2 = BashOperator.partial(\n"
                "    task_id='via_var',\n"
                "    bash_command=CMD,\n"
                ")\n"
            ),
        )
        dag_findings = guardrails.analyze_source(bad_dag, bad_dag.read_text(encoding="utf-8"))
        assert [f.rule for f in dag_findings] == [
            guardrails.RULE_UNSAFE_BASH_TEMPLATE,
            guardrails.RULE_UNSAFE_BASH_TEMPLATE,
        ]

        # 3. Two-step self._session assignment, getattr(..., 'close') in finally, and wrapper ownership pass.
        good_res = _write(
            tmp_path / "scrapers" / "demo" / "resource_good.py",
            (
                "import requests\n"
                "class LazyClient:\n"
                "    def session(self):\n"
                "        s = requests.Session()\n"
                "        s.trust_env = False\n"
                "        self._session = s\n"
                "        return self._session\n"
                "    def recycle(self):\n"
                "        replacement = self._configure(requests.Session())\n"
                "        self._session = replacement\n"
                "def probe_with_getattr_close() -> None:\n"
                "    client = requests.Session()\n"
                "    try:\n"
                "        pass\n"
                "    finally:\n"
                "        closer = getattr(client, 'close', None)\n"
                "        if callable(closer):\n"
                "            closer()\n"
                "def wrapped_transport(Wrapper) -> None:\n"
                "    try:\n"
                "        t = Wrapper(requests.Session())\n"
                "    finally:\n"
                "        t.close()\n"
            ),
        )
        assert guardrails.analyze_source(good_res, good_res.read_text(encoding="utf-8")) == []

        # 4. Raw-store sha256().hexdigest() and explicit '..' + '/' guard pass while unvalidated f-string fails.
        good_raw = _write(
            tmp_path / "scrapers" / "demo" / "raw_store.py",
            (
                "import hashlib\n"
                "from pathlib import Path, PurePosixPath\n"
                "def lock_file(root: Path, key: str) -> Path:\n"
                "    digest = hashlib.sha256(key.encode('utf-8')).hexdigest()\n"
                "    return root / f'snapshot-{digest}.lock'\n"
                "def checked_rel(root_str: str, relative: str) -> str:\n"
                "    if relative.startswith('/') or any(p in ('.', '..') for p in relative.split('/')):\n"
                "        raise ValueError('unsafe')\n"
                "    pure = PurePosixPath(relative)\n"
                "    return str(PurePosixPath(root_str) / pure)\n"
            ),
        )
        assert guardrails.analyze_source(good_raw, good_raw.read_text(encoding="utf-8")) == []

        # 5. audit_diff scans deploy/ and scripts/ in addition to scrapers/ and dags/.
        repo = tmp_path / "repo_roots"
        repo.mkdir()
        _git(repo, "init")
        _git(repo, "config", "user.email", "ci@example.com")
        _git(repo, "config", "user.name", "CI")
        _write(repo / "README.md", "init\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "init")
        base = _git(repo, "rev-parse", "HEAD")

        _write(
            repo / "deploy" / "espn" / "dags" / "dag_espn.py",
            (
                "from airflow.operators.bash import BashOperator\n"
                "t = BashOperator(task_id='x', bash_command='echo {{ ds }}')\n"
            ),
        )
        _write(
            repo / "scripts" / "helper.py",
            "import gzip\ndef load(b: bytes) -> bytes:\n    return gzip.decompress(b)\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "add deploy and scripts violations")
        capsys.readouterr()
        rc = guardrails.main(
            ["--repo-root", str(repo), "--base", base, "--head", "HEAD", "--check", "--json"]
        )
        assert rc == 1
        payload = json.loads(capsys.readouterr().out)
        assert {(item["path"], item["rule"]) for item in payload["findings"]} == {
            ("deploy/espn/dags/dag_espn.py", guardrails.RULE_UNSAFE_BASH_TEMPLATE),
            ("scripts/helper.py", guardrails.RULE_UNBOUNDED_GZIP),
        }

    def test_wave4_diamond_chains_cycles_augassign_and_flock_var(self, tmp_path: Path) -> None:
        # 1. 30-step diamond chain (2^30 paths without graph visited_nodes) + mutual cycle + += AugAssign.
        diamond_lines = [
            "from airflow.operators.bash import BashOperator",
            "s0 = 'echo ok'",
        ]
        for idx in range(1, 31):
            diamond_lines.append(f"s{idx} = s{idx - 1} + s{idx - 1}")
        diamond_lines.extend(
            [
                "t_safe = BashOperator(task_id='safe_diamond', bash_command=s30)",
                "a = b",
                "b = a + '{{ ds }}'",
                "t_cycle = BashOperator(task_id='cycle_jinja', bash_command=a)",
                "cmd = 'python run.py'",
                "cmd += ' --season {{ params.season }}'",
                "t_aug = BashOperator(task_id='aug_jinja', bash_command=cmd)",
            ]
        )
        dag_edge = _write(tmp_path / "dags" / "dag_diamond.py", "\n".join(diamond_lines) + "\n")
        edge_findings = guardrails.analyze_source(dag_edge, dag_edge.read_text(encoding="utf-8"))
        assert [(f.rule, f.line) for f in edge_findings] == [
            (guardrails.RULE_UNSAFE_BASH_TEMPLATE, 36),
            (guardrails.RULE_UNSAFE_BASH_TEMPLATE, 39),
        ]

        # 2. flock lock variable exempted while non-atomic state write in the same flock function is still caught.
        mixed_flock = _write(
            tmp_path / "deploy" / "demo" / "state_flock_mixed.py",
            (
                "import fcntl\n"
                "from pathlib import Path\n"
                "def update_with_lock(lock_dir: Path) -> None:\n"
                "    lock_path = lock_dir / 'lock'\n"
                "    with lock_path.open('w') as lock_fh:\n"
                "        fcntl.flock(lock_fh, fcntl.LOCK_EX)\n"
                "        with open(lock_dir / 'state.json', 'w', encoding='utf-8') as st:\n"
                "            st.write('{}')\n"
            ),
        )
        flock_findings = guardrails.analyze_source(mixed_flock, mixed_flock.read_text(encoding="utf-8"))
        assert [(f.rule, f.line) for f in flock_findings] == [
            (guardrails.RULE_NON_ATOMIC_STATE_WRITE, 7),
        ]

        # 3. Non-raising if branch with raising else branch must NOT qualify as a raw_store path guard.
        bad_raw_else = _write(
            tmp_path / "scrapers" / "demo" / "raw_store.py",
            (
                "from pathlib import Path\n"
                "def unsafe_guard(root: Path, rel: str, ok: bool) -> Path:\n"
                "    if rel.startswith('/') or '..' in rel.split('/'):\n"
                "        pass\n"
                "    elif not ok:\n"
                "        raise ValueError('other')\n"
                "    return root / rel\n"
            ),
        )
        raw_findings = guardrails.analyze_source(bad_raw_else, bad_raw_else.read_text(encoding="utf-8"))
        assert [f.rule for f in raw_findings] == [guardrails.RULE_RAW_PATH_TRAVERSAL]
