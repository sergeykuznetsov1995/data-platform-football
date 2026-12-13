"""
Unit tests for scripts/select_tests_by_diff.py (#2244).

Strategy
--------
The selector is a top-level script (not a package), loaded via
``importlib.util`` from its absolute path — same pattern as
``test_audit_silver_charter.py``. ``select_tests``/``classify``/``derive_stem``
are pure functions over string lists, so mapping behaviour is tested by
injection (no git, no repo). CLI behaviour is tested through ``main()`` with
``scan_available_tests``/``REPO_ROOT`` monkeypatched; real-git integration
cases build a throwaway repository under ``tmp_path``.

Coverage map (issue #2244 test plan):
- groups 1-8: mapping table, FULL escalations, stem boundaries,
  no-test-mapping, short stems, unmapped paths, deleted files, multi-file.
- group 9: CLI contract (json / pytest-args / exit codes / determinism).
- group 10: real-git integration against throwaway tmp_path repositories
  (default merge-base base, --worktree staged+unstaged, --no-renames vs
  diff.renames config, bad --base ref).
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / 'scripts' / 'select_tests_by_diff.py'


def _load_module():
    spec = importlib.util.spec_from_file_location('select_tests_by_diff', _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None, f'cannot load {_SCRIPT_PATH}'
    mod = importlib.util.module_from_spec(spec)
    sys.modules['select_tests_by_diff'] = mod
    spec.loader.exec_module(mod)
    return mod


mod = _load_module()

AVAILABLE = [
    'tests/unit/dags/test_dag_espn_current.py',
    'tests/unit/dags/test_dag_ingest_fbref.py',
    'tests/unit/dags/test_transfermarkt_registry_publish.py',
    'tests/unit/deploy/test_clubelo_watchdog_source_identity.py',
    'tests/unit/scrapers/test_base_scraper.py',
    'tests/unit/scrapers/test_clubelo_trino_load_meter.py',
    'tests/unit/scrapers/test_fbref_html_parser.py',
    'tests/unit/scrapers/test_run_sofascore_scraper.py',
    'tests/unit/scrapers/test_transfermarkt_attendance.py',
    'tests/unit/scripts/test_audit_silver_charter.py',
    'tests/unit/sql/test_dim_competition_render.py',
    'tests/unit/sql/test_espn_match_silver.py',
    'tests/unit/sql/test_espn_match_events_silver.py',
    'tests/unit/utils/test_xref_player_resolver.py',
    'tests/unit/utils/test_xref_player_resolver_dob.py',
    'tests/unit/utils/test_xref_player_resolver_v2.py',
]


# ---------------------------------------------------------------------------
# Group 1: code -> test mapping (stem search, cross-directory, suffixes)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('changed', 'expected'),
    [
        # source-prefix case: module parsers under fbref -> fbref_html_parser
        ('scrapers/fbref/html_parser.py',
         ['tests/unit/scrapers/test_fbref_html_parser.py']),
        # cross-directory: dags/scripts runner lives in tests/unit/scrapers
        ('dags/scripts/run_sofascore_scraper.py',
         ['tests/unit/scrapers/test_run_sofascore_scraper.py']),
        # cross-directory: dags/utils module tested under tests/unit/dags
        ('dags/utils/transfermarkt_registry_publish.py',
         ['tests/unit/dags/test_transfermarkt_registry_publish.py']),
        # dag file maps to its dag test
        ('dags/dag_ingest_fbref.py',
         ['tests/unit/dags/test_dag_ingest_fbref.py']),
        # plain scripts/ mapping
        ('scripts/audit_silver_charter.py',
         ['tests/unit/scripts/test_audit_silver_charter.py']),
        # sql template mapping (render tests)
        ('dags/sql/gold/dim_competition.sql.j2',
         ['tests/unit/sql/test_dim_competition_render.py']),
        # suffix variants are all selected
        ('dags/utils/xref_player_resolver.py',
         ['tests/unit/utils/test_xref_player_resolver.py',
          'tests/unit/utils/test_xref_player_resolver_dob.py',
          'tests/unit/utils/test_xref_player_resolver_v2.py']),
        # over-selection by word boundary is accepted (events test too)
        ('dags/sql/silver/espn_match.sql',
         ['tests/unit/sql/test_espn_match_events_silver.py',
          'tests/unit/sql/test_espn_match_silver.py']),
        # a changed unit test selects itself
        ('tests/unit/scripts/test_audit_silver_charter.py',
         ['tests/unit/scripts/test_audit_silver_charter.py']),
        # source-scoped top-level fixtures
        ('tests/fixtures/transfermarkt/attendance/with_league_table.html',
         ['tests/unit/dags/test_transfermarkt_registry_publish.py',
          'tests/unit/scrapers/test_transfermarkt_attendance.py']),
        ('tests/fixtures/sofascore_season_76986_rounds.json',
         ['tests/unit/scrapers/test_run_sofascore_scraper.py']),
        ('tests/fixtures/sofascore_scope_767_69577/x.json',
         ['tests/unit/scrapers/test_run_sofascore_scraper.py']),
        # source-scoped deploy code, scripts, and patches
        ('deploy/espn/dags/dag_espn_current.py',
         ['tests/unit/dags/test_dag_espn_current.py',
          'tests/unit/sql/test_espn_match_events_silver.py',
          'tests/unit/sql/test_espn_match_silver.py']),
        ('deploy/clubelo/trino_load_meter.py',
         ['tests/unit/deploy/test_clubelo_watchdog_source_identity.py',
          'tests/unit/scrapers/test_clubelo_trino_load_meter.py']),
        ('deploy/clubelo/clubelo_trino_ro.sh',
         ['tests/unit/deploy/test_clubelo_watchdog_source_identity.py',
          'tests/unit/scrapers/test_clubelo_trino_load_meter.py']),
        ('deploy/clubelo/x.patch',
         ['tests/unit/deploy/test_clubelo_watchdog_source_identity.py',
          'tests/unit/scrapers/test_clubelo_trino_load_meter.py']),
        ('deploy/clubelo/x.sql.j2',
         ['tests/unit/deploy/test_clubelo_watchdog_source_identity.py',
          'tests/unit/scrapers/test_clubelo_trino_load_meter.py']),
        # source-scoped configs map to the source's tests
        ('configs/espn/live_targets.json',
         ['tests/unit/dags/test_dag_espn_current.py',
          'tests/unit/sql/test_espn_match_events_silver.py',
          'tests/unit/sql/test_espn_match_silver.py']),
        ('configs/transfermarkt/registry_policy.json',
         ['tests/unit/dags/test_transfermarkt_registry_publish.py',
          'tests/unit/scrapers/test_transfermarkt_attendance.py']),
        # leading ./ path segments are normalized before classify/test lookup
        ('./tests/unit/scripts/test_audit_silver_charter.py',
         ['tests/unit/scripts/test_audit_silver_charter.py']),
    ],
)
def test_mapping_selects_expected_tests(changed, expected):
    verdict, payload = mod.select_tests([changed], AVAILABLE)
    assert verdict == 'list'
    assert payload == expected


@pytest.mark.parametrize(
    ('changed', 'expected_source_test'),
    [
        ('configs/espn/live_targets.json', 'tests/unit/dags/test_dag_espn_current.py'),
        ('configs/fotmob/competitions.json', 'tests/unit/configs/test_fotmob_silver_core_schema.py'),
        ('configs/sofascore/tournaments.json', 'tests/unit/scrapers/test_run_sofascore_scraper.py'),
        ('configs/transfermarkt/registry_policy.json', 'tests/unit/dags/test_transfermarkt_registry_publish.py'),
    ],
)
def test_source_config_includes_tournament_source_ids_when_present(
    changed, expected_source_test
):
    available = [
        *AVAILABLE,
        'tests/unit/configs/test_fotmob_silver_core_schema.py',
        'tests/unit/configs/test_tournament_source_ids.py',
    ]
    verdict, payload = mod.select_tests([changed], available)
    assert verdict == 'list'
    assert expected_source_test in payload
    assert 'tests/unit/configs/test_tournament_source_ids.py' in payload


def test_source_config_includes_cross_named_consumers_when_present():
    available = [
        *AVAILABLE,
        'tests/unit/configs/test_fotmob_silver_core_schema.py',
        'tests/unit/configs/test_tournament_source_ids.py',
        'tests/unit/scripts/test_filter_proxy.py',
        'tests/unit/scrapers/test_silver_tasks.py',
        'tests/unit/sql/test_silver_dedup_hardening_464.py',
        'tests/unit/sql/test_xref_manager_sql.py',
        'tests/unit/sql/test_xref_match_sql.py',
        'tests/unit/sql/test_xref_referee_logic.py',
        'tests/unit/sql/test_xref_referee_sql.py',
        'tests/unit/sql/test_xref_team_sql.py',
        'tests/unit/utils/test_medallion_config.py',
    ]
    verdict_ss, payload_ss = mod.select_tests(
        ['configs/sofascore/workload_policy.json'], available
    )
    assert verdict_ss == 'list'
    assert 'tests/unit/scripts/test_filter_proxy.py' in payload_ss

    verdict_fm, payload_fm = mod.select_tests(
        ['configs/fotmob/competitions.json'], available
    )
    assert verdict_fm == 'list'
    for expected in mod.CONFIG_EXTRA_TESTS['fotmob']:
        assert expected in payload_fm


# ---------------------------------------------------------------------------
# Group 2: FULL escalations (path -> reason)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('changed', 'reason'),
    [
        ('tests/unit/dags/conftest.py', 'conftest'),
        ('tests/unit/scrapers/conftest.py', 'conftest'),
        ('conftest.py', 'conftest'),
        ('pyproject.toml', 'pytest-config'),
        ('requirements-ci.txt', 'requirements'),
        ('requirements/test/fbref-py312.lock', 'requirements'),
        ('requirements/test/x.in', 'requirements'),
        ('.github/workflows/ci.yml', 'workflow'),
        ('scripts/select_tests_by_diff.py', 'test-selector'),
        ('scrapers/base/scraper.py', 'scraper-base'),
        ('scrapers/utils/proxy_manager.py', 'scraper-shared-utils'),
        ('scrapers/fotmob/__init__.py', 'package-init'),
        ('dags/utils/__init__.py', 'package-init'),
        ('tests/unit/configs/__init__.py', 'package-init'),
        ('tests/unit/fixtures/raw_payload.json', 'fixtures'),
        ('tests/unit/dags/fixtures/mini.html', 'fixtures'),
        ('tests/fixtures/bronze_schemas.json', 'fixtures'),
        ('configs/medallion/leagues.yaml', 'configs'),
        ('configs/seaweedfs/s3.config.json', 'configs'),
        ('configs/proxy_filter/blocklist.txt', 'configs'),
        ('configs/soccerdata/league_dict.json', 'configs'),
        ('configs/top_level.yaml', 'configs'),
        ('dags/plugins/whoscored_bootstrap_timetable.py', 'dag-plugins'),
        ('tests/integration/test_real_requests.py', 'tests-non-unit'),
        ('tests/integration/scrapers/conftest.py', 'conftest'),
        ('deploy/fotmob/docker-compose.yml', 'unmapped-path'),
        ('deploy/clubelo/__init__.py', 'unmapped-path'),
        ('deploy/shared_writer/writer.py', 'unmapped-path'),
        ('deploy/shared_dependencies/x.py', 'unmapped-path'),
        ('./scripts/select_tests_by_diff.py', 'test-selector'),
        ('docker/images/airflow/Dockerfile', 'unmapped-path'),
        ('compose.yaml', 'unmapped-path'),
        ('Makefile', 'unmapped-path'),
        ('.env.example', 'unmapped-path'),
    ],
)
def test_full_escalations(changed, reason):
    verdict, payload = mod.select_tests([changed], AVAILABLE)
    assert verdict == 'full'
    assert payload == [(changed, reason)]


# ---------------------------------------------------------------------------
# Group 3: stem word boundaries
# ---------------------------------------------------------------------------


def test_short_stem_word_boundary_no_false_match():
    # `base` must NOT match `database_x` (no word boundary before "base")
    verdict, payload = mod.select_tests(
        ['scrapers/espn/base.py'],
        ['tests/unit/scrapers/test_database_x.py'],
    )
    assert verdict == 'full'
    assert payload == [('scrapers/espn/base.py', 'no-test-mapping')]


def test_scraper_base_full_regardless_of_matches():
    verdict, payload = mod.select_tests(
        ['scrapers/base/anything.py'],
        ['tests/unit/scrapers/test_base_scraper.py'],
    )
    assert verdict == 'full'
    assert payload == [('scrapers/base/anything.py', 'scraper-base')]


# ---------------------------------------------------------------------------
# Group 4: no-test-mapping and docs-only diffs
# ---------------------------------------------------------------------------


def test_code_without_tests_escalates():
    verdict, payload = mod.select_tests(['scrapers/espn/new_module.py'], AVAILABLE)
    assert verdict == 'full'
    assert payload == [('scrapers/espn/new_module.py', 'no-test-mapping')]


def test_source_fixture_without_tests_escalates():
    verdict, payload = mod.select_tests(['tests/fixtures/understat/a.html'], AVAILABLE)
    assert verdict == 'full'
    assert payload == [('tests/fixtures/understat/a.html', 'no-test-mapping')]


def test_docs_and_github_contribute_nothing():
    verdict, payload = mod.select_tests(
        ['README.md', 'docs/design/x.md', '.github/ISSUE_TEMPLATE/task.md', 'deploy/espn/README.md'],
        AVAILABLE,
    )
    assert verdict == 'list'
    assert payload == []


# ---------------------------------------------------------------------------
# Group 5: short stems
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'changed',
    ['scrapers/espn/abc.py', 'dags/sql/silver/x.py', 'scripts/ab.py'],
)
def test_short_stem_escalates(changed):
    verdict, payload = mod.select_tests([changed], AVAILABLE)
    assert verdict == 'full'
    assert payload == [(changed, 'short-stem')]


def test_short_stem_escalates_even_with_matching_test():
    # a short stem escalates unconditionally, even when a name-matching
    # test exists ("abc" would match tests/unit/scrapers/test_abc.py)
    verdict, payload = mod.select_tests(
        ['scrapers/espn/abc.py'], ['tests/unit/scrapers/test_abc.py']
    )
    assert verdict == 'full'
    assert payload == [('scrapers/espn/abc.py', 'short-stem')]


# ---------------------------------------------------------------------------
# Group 6: unmapped roots
# ---------------------------------------------------------------------------


def test_unmapped_roots_escalate():
    for path in ('deploy/x.yml', 'compose.yaml', 'Makefile'):
        verdict, payload = mod.select_tests([path], AVAILABLE)
        assert verdict == 'full'
        assert payload == [(path, 'unmapped-path')]


def test_dags_sql_unknown_extension_does_not_map():
    # not .sql/.sql.j2 -> not code for the stem search; no crash, plain FULL
    verdict, payload = mod.select_tests(['dags/sql/gold/data.yaml'], AVAILABLE)
    assert verdict == 'full'
    assert payload == [('dags/sql/gold/data.yaml', 'unmapped-path')]


# ---------------------------------------------------------------------------
# Group 7: deleted files
# ---------------------------------------------------------------------------


def test_deleted_source_maps_by_stem():
    # path need not exist on disk; stem search still applies
    verdict, payload = mod.select_tests(
        ['scrapers/fbref/html_parser.py'], AVAILABLE
    )
    assert verdict == 'list'
    assert 'tests/unit/scrapers/test_fbref_html_parser.py' in payload


def test_deleted_test_is_dropped():
    # a changed test file missing from available (deleted) contributes nothing
    verdict, payload = mod.select_tests(
        ['tests/unit/scrapers/test_gone.py'], AVAILABLE
    )
    assert verdict == 'list'
    assert payload == []


# ---------------------------------------------------------------------------
# Group 8: multi-file behaviour
# ---------------------------------------------------------------------------


def test_union_dedup_sorted_and_full_wins():
    verdict, payload = mod.select_tests(
        [
            'scrapers/fbref/html_parser.py',
            'scripts/audit_silver_charter.py',
            'dags/utils/xref_player_resolver.py',
            'dags/dag_ingest_fbref.py',
            'scripts/audit_silver_charter.py',
        ],
        AVAILABLE,
    )
    assert verdict == 'list'
    assert payload == sorted(set(payload))
    assert 'tests/unit/scrapers/test_fbref_html_parser.py' in payload
    assert 'tests/unit/utils/test_xref_player_resolver_v2.py' in payload


def test_multiple_full_triggers_all_reported_sorted_by_path():
    verdict, payload = mod.select_tests(
        ['pyproject.toml', 'tests/unit/dags/conftest.py'], AVAILABLE
    )
    assert verdict == 'full'
    # sorted() over (path, reason) tuples: 'p' < 't', so pyproject.toml first
    assert payload == [
        ('pyproject.toml', 'pytest-config'),
        ('tests/unit/dags/conftest.py', 'conftest'),
    ]


def test_full_wins_over_mappable_code_paths():
    verdict, payload = mod.select_tests(
        ['scrapers/fbref/html_parser.py', 'pyproject.toml'], AVAILABLE
    )
    assert verdict == 'full'
    assert payload == [('pyproject.toml', 'pytest-config')]


# ---------------------------------------------------------------------------
# Group 9: CLI contract (git-free paths via --files and monkeypatched scan)
# ---------------------------------------------------------------------------


def _run_main(capsys, monkeypatch, argv, available=AVAILABLE):
    monkeypatch.setattr(mod, 'REPO_ROOT', Path('/nonexistent-repo'))
    monkeypatch.setattr(
        mod, 'scan_available_tests', lambda root: list(available)
    )
    code = mod.main(argv)
    out = capsys.readouterr().out
    return code, out


def test_cli_files_list_output(capsys, monkeypatch):
    code, out = _run_main(
        capsys,
        monkeypatch,
        ['--files', 'scrapers/fbref/html_parser.py'],
    )
    assert code == 0
    assert out.strip() == 'tests/unit/scrapers/test_fbref_html_parser.py'


def test_cli_files_empty_output(capsys, monkeypatch):
    code, out = _run_main(capsys, monkeypatch, ['--files', 'README.md'])
    assert code == 0
    assert out == ''


def test_cli_full_line_and_exit_zero(capsys, monkeypatch):
    code, out = _run_main(capsys, monkeypatch, ['--files', 'pyproject.toml'])
    assert code == 0
    assert out.startswith('FULL pytest-config: pyproject.toml')


def test_cli_pytest_args_full_prints_tests_unit(capsys, monkeypatch):
    code, out = _run_main(
        capsys, monkeypatch, ['--files', 'pyproject.toml', '--pytest-args']
    )
    assert code == 0
    assert out.strip() == 'tests/unit'


def test_cli_json_schema(capsys, monkeypatch):
    code, out = _run_main(
        capsys,
        monkeypatch,
        ['--files', 'dags/utils/xref_player_resolver.py', '--json'],
    )
    assert code == 0
    data = json.loads(out)
    assert data['status'] == 'list'
    assert data['tests'] == [
        'tests/unit/utils/test_xref_player_resolver.py',
        'tests/unit/utils/test_xref_player_resolver_dob.py',
        'tests/unit/utils/test_xref_player_resolver_v2.py',
    ]
    assert data['full_triggers'] == []
    assert data['base'] is None and data['head'] is None


def test_cli_json_full_triggers(capsys, monkeypatch):
    code, out = _run_main(
        capsys,
        monkeypatch,
        ['--files', 'pyproject.toml', 'README.md', '--json'],
    )
    assert code == 0
    data = json.loads(out)
    assert data['status'] == 'full'
    assert data['tests'] == []
    assert data['full_triggers'] == [
        {'path': 'pyproject.toml', 'reason': 'pytest-config'}
    ]


def test_cli_git_failure_exit_three(monkeypatch, capsys):
    def boom(*args, **kwargs):
        raise RuntimeError('not a git repository')

    monkeypatch.setattr(mod, 'resolve_diff', boom)
    code = mod.main([])
    assert code == 3


def test_cli_determinism(capsys, monkeypatch):
    outs = []
    for _ in range(2):
        code, out = _run_main(
            capsys, monkeypatch, ['--files', 'dags/dag_ingest_fbref.py', '--json']
        )
        assert code == 0
        outs.append(out)
    assert outs[0] == outs[1]


# ---------------------------------------------------------------------------
# Group 10: real-git integration (offline tmp_path repos; git required)
# ---------------------------------------------------------------------------

GIT = shutil.which('git')

pytestmark_git = pytest.mark.skipif(GIT is None, reason='git not available')


def _init_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    subprocess.run(
        ['git', 'init', '-q', '-b', 'master', str(repo)], check=True
    )
    subprocess.run(
        ['git', '-C', str(repo), 'config', 'user.email', 't@example.com'],
        check=True,
    )
    subprocess.run(
        ['git', '-C', str(repo), 'config', 'user.name', 'T'], check=True
    )
    return repo


def _commit(repo: Path, message: str) -> None:
    subprocess.run(['git', '-C', str(repo), 'add', '-A'], check=True)
    subprocess.run(
        ['git', '-C', str(repo), 'commit', '-q', '-m', message], check=True
    )


def _write(repo: Path, rel: str, text: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')


@pytestmark_git
def test_real_git_merge_base_excludes_advanced_master(tmp_path, monkeypatch, capsys):
    """Branch diff must NOT include master-only changes (three-dot diff).

    master advanced past the branch point with a FULL-triggering edit
    (scrapers/base/scraper.py); the branch carries its own mappable edit.
    The default base (merge-base HEAD origin/master) must diff against the
    branch point, so the verdict stays focused on the branch change.
    """
    repo = _init_repo(tmp_path)
    _write(repo, 'scrapers/base/scraper.py', 'BASE = 1\n')
    _write(repo, 'scrapers/fbref/html_parser.py', 'def parse():\n    return 1\n')
    _write(
        repo,
        'tests/unit/scrapers/test_fbref_html_parser.py',
        'def test_parse():\n    assert True\n',
    )
    _commit(repo, 'initial')

    subprocess.run(
        ['git', '-C', str(repo), 'checkout', '-q', '-b', 'feature'], check=True
    )

    # master-only edit AFTER the branch point (would give FULL scraper-base)
    subprocess.run(
        ['git', '-C', str(repo), 'checkout', '-q', 'master'], check=True
    )
    _write(repo, 'scrapers/base/scraper.py', 'BASE = 2\n')
    _commit(repo, 'master-only scraper/base edit')
    master_sha = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', 'master'],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    subprocess.run(
        [
            'git',
            '-C',
            str(repo),
            'update-ref',
            'refs/remotes/origin/master',
            master_sha,
        ],
        check=True,
    )

    # branch-only mappable edit
    subprocess.run(
        ['git', '-C', str(repo), 'checkout', '-q', 'feature'], check=True
    )
    _write(repo, 'scrapers/fbref/html_parser.py', 'def parse():\n    return 2\n')
    _commit(repo, 'branch-only html_parser edit')

    monkeypatch.setattr(mod, 'REPO_ROOT', repo)
    code = mod.main([])
    out = capsys.readouterr().out
    assert code == 0
    # focused on the branch change; master-only path never enters the diff
    assert out.strip() == 'tests/unit/scrapers/test_fbref_html_parser.py'


@pytestmark_git
def test_real_git_worktree_sees_staged_and_unstaged(tmp_path, monkeypatch, capsys):
    """--worktree must see both staged and unstaged changes."""
    repo = _init_repo(tmp_path)
    _write(repo, 'scrapers/fbref/html_parser.py', 'v1\n')
    _write(repo, 'scrapers/espn/match_feed.py', 'v1\n')
    _write(
        repo,
        'tests/unit/scrapers/test_fbref_html_parser.py',
        'def test_parse():\n    assert True\n',
    )
    _write(
        repo,
        'tests/unit/scrapers/test_match_feed.py',
        'def test_feed():\n    assert True\n',
    )
    _commit(repo, 'initial')

    _write(repo, 'scrapers/fbref/html_parser.py', 'v2 staged\n')
    subprocess.run(
        ['git', '-C', str(repo), 'add', 'scrapers/fbref/html_parser.py'],
        check=True,
    )
    _write(repo, 'scrapers/espn/match_feed.py', 'v2 unstaged\n')

    monkeypatch.setattr(mod, 'REPO_ROOT', repo)
    code = mod.main(['--worktree', '--base', 'HEAD'])
    out = capsys.readouterr().out
    assert code == 0
    assert out.splitlines() == [
        'tests/unit/scrapers/test_fbref_html_parser.py',
        'tests/unit/scrapers/test_match_feed.py',
    ]


@pytestmark_git
def test_real_git_no_renames_keeps_old_full_path(tmp_path, monkeypatch, capsys):
    """git mv out of a FULL directory must still trigger on the old path.

    diff.renames is enabled in the repo config; the selector's --no-renames
    must override it so the deleted old path (scrapers/base/x.py) reaches
    classify and escalates to FULL scraper-base.
    """
    repo = _init_repo(tmp_path)
    _write(repo, 'scrapers/base/x.py', 'v1\n')
    _commit(repo, 'initial')

    subprocess.run(
        ['git', '-C', str(repo), 'config', 'diff.renames', 'true'], check=True
    )
    (repo / 'scrapers' / 'fotmob').mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ['git', '-C', str(repo), 'mv', 'scrapers/base/x.py', 'scrapers/fotmob/x.py'],
        check=True,
    )

    monkeypatch.setattr(mod, 'REPO_ROOT', repo)
    code = mod.main(['--worktree', '--base', 'HEAD'])
    out = capsys.readouterr().out
    assert code == 0
    assert out.startswith('FULL scraper-base: scrapers/base/x.py')


@pytestmark_git
def test_real_git_bad_ref_exit_three(tmp_path, monkeypatch, capsys):
    """A bad --base ref must exit 3 without stdout output."""
    repo = _init_repo(tmp_path)
    _write(repo, 'README.md', 'x\n')
    _commit(repo, 'initial')

    monkeypatch.setattr(mod, 'REPO_ROOT', repo)
    code = mod.main(['--base', 'deadbeef'])
    captured = capsys.readouterr()
    assert code == 3
    assert captured.out == ''
    assert captured.err.strip() != ''


# ---------------------------------------------------------------------------
# Group 11: blind-spot regressions (cross-source stems, shared proxy/schemas,
#           docs SQL/CSV, .gitignore, README contracts, AST direct importers)
# ---------------------------------------------------------------------------


def test_cross_source_and_neutral_generic_stem_collisions_escalate():
    """Generic scraper stems must NOT match foreign or neutral/infra tests."""
    pool = [
        'tests/unit/scrapers/test_espn_parsers.py',
        'tests/unit/scrapers/test_fotmob_parsers.py',
        'tests/unit/scrapers/test_parsers.py',
        'tests/unit/scrapers/test_constants.py',
        'tests/unit/scrapers/test_flaresolverr_client.py',
        'tests/unit/scrapers/test_retry_policy.py',
        'tests/unit/scrapers/test_iceberg_writer.py',
        'tests/unit/dags/test_dag_master_pipeline_fail_closed.py',
        'tests/unit/dq/test_coverage.py',
        'tests/unit/espn/test_parsers.py',
    ]
    for path in (
        'scrapers/understat/parsers.py',
        'scrapers/understat/constants.py',
        'scrapers/whoscored/client.py',
        'scrapers/understat/policy.py',
        'scrapers/understat/pipeline.py',
        'scrapers/understat/writer.py',
        'scrapers/whoscored/coverage.py',
    ):
        verdict, payload = mod.select_tests([path], pool)
        assert verdict == 'full', f'{path} unexpectedly returned {payload}'
        assert payload == [(path, 'no-test-mapping')]


def test_cross_source_stem_filters_foreign_noise_when_own_test_exists():
    pool = [
        'tests/unit/scrapers/test_espn_parsers.py',
        'tests/unit/scrapers/test_fotmob_parsers.py',
        'tests/unit/scrapers/test_understat_parsers.py',
    ]
    verdict, payload = mod.select_tests(['scrapers/understat/parsers.py'], pool)
    assert verdict == 'list'
    assert payload == ['tests/unit/scrapers/test_understat_parsers.py']


@pytest.mark.parametrize(
    ('changed', 'reason'),
    [
        ('scrapers/schemas/fbref.py', 'scraper-schemas'),
        ('scrapers/schemas/whoscored.py', 'scraper-schemas'),
        ('scrapers/schemas/common.py', 'scraper-schemas'),
        ('scripts/proxy_filter/filter_proxy.py', 'shared-proxy'),
        ('scripts/fbref_proxy/filter_proxy.py', 'shared-proxy'),
        ('scripts/flaresolverr_extended.py', 'shared-proxy'),
    ],
)
def test_shared_schemas_and_proxy_gateways_escalate_to_full(changed, reason):
    verdict, payload = mod.select_tests([changed], AVAILABLE)
    assert verdict == 'full'
    assert payload == [(changed, reason)]


@pytest.mark.parametrize('src', ['capology', 'matchhistory', 'sofifa'])
def test_all_eleven_known_sources_recognized_for_configs(src):
    own_test = f'tests/unit/scrapers/test_{src}_scraper.py'
    verdict, payload = mod.select_tests(
        [f'configs/{src}/targets.json'], [own_test]
    )
    assert verdict == 'list'
    assert payload == [own_test]


def test_docs_sql_maps_by_stem_and_unreferenced_csv_or_gitignore_escalates():
    sql_test = 'tests/unit/sql/test_fbref_male_completeness_control_sql.py'
    verdict, payload = mod.select_tests(
        ['docs/operations/sql/fbref_male_completeness_control.sql'],
        [*AVAILABLE, sql_test],
    )
    assert verdict == 'list'
    assert payload == [sql_test]

    for unref in (
        'docs/research/fotmob-scope/untested.csv',
        '.gitignore',
    ):
        v_unref, p_unref = mod.select_tests([unref], AVAILABLE)
        assert v_unref == 'full'
        assert p_unref == [(unref, 'no-test-mapping')]


def test_disk_ast_imports_and_literal_path_references_selected(tmp_path):
    """Real on-disk tests/unit resolves AST imports, Path segments, and README contracts."""
    _write(
        tmp_path,
        'tests/unit/scrapers/test_understat_anomalies.py',
        'from scrapers.understat.parsers import parse_shot\n'
        'def test_x():\n    assert True\n',
    )
    _write(
        tmp_path,
        'tests/unit/scrapers/test_espn_parsers.py',
        'def test_foreign():\n    assert True\n',
    )
    _write(
        tmp_path,
        'tests/unit/sql/test_clubelo_sql.py',
        'from pathlib import Path\n'
        'AUDIT = Path("scripts") / "audit_silver_charter.py"\n',
    )
    _write(
        tmp_path,
        'tests/unit/scripts/test_gate.py',
        'def test_g(repo_root):\n    assert (repo_root / ".gitignore").is_file()\n',
    )
    _write(
        tmp_path,
        'tests/unit/deploy/test_espn_doc_contract.py',
        'DOC = "deploy/espn/README.md"\n',
    )
    _write(
        tmp_path,
        'tests/unit/scripts/test_fotmob_csv.py',
        'CSV = "docs/research/fotmob-scope/scope-registry.csv"\n',
    )
    _write(
        tmp_path,
        'tests/unit/deploy/test_parent_readme.py',
        'from pathlib import Path\n'
        'ROOT = Path(__file__).resolve().parents[3]\n'
        'AUTO = ROOT / "deploy" / "clubelo" / "auto_deliver.sh"\n'
        'README = AUTO.parent / "README.md"\n',
    )
    avail = mod.scan_available_tests(tmp_path)

    # AUTO.parent / "README.md" resolves deploy/clubelo/README.md
    v_parent, p_parent = mod.select_tests(
        ['deploy/clubelo/README.md'], avail, repo_root=tmp_path
    )
    assert v_parent == 'list'
    assert p_parent == ['tests/unit/deploy/test_parent_readme.py']

    # 1. Understat module selects its AST importer and drops foreign espn_parsers
    v1, p1 = mod.select_tests(
        ['scrapers/understat/parsers.py'], avail, repo_root=tmp_path
    )
    assert v1 == 'list'
    assert p1 == ['tests/unit/scrapers/test_understat_anomalies.py']

    # 2. Path segment resolution for scripts/audit_silver_charter.py
    v2, p2 = mod.select_tests(
        ['scripts/audit_silver_charter.py'], avail, repo_root=tmp_path
    )
    assert v2 == 'list'
    assert p2 == ['tests/unit/sql/test_clubelo_sql.py']

    # 3. .gitignore, CSV under docs/, and contract-tested deploy/espn/README.md
    v3, p3 = mod.select_tests(['.gitignore'], avail, repo_root=tmp_path)
    assert v3 == 'list'
    assert p3 == ['tests/unit/scripts/test_gate.py']

    v4, p4 = mod.select_tests(
        ['docs/research/fotmob-scope/scope-registry.csv'],
        avail,
        repo_root=tmp_path,
    )
    assert v4 == 'list'
    assert p4 == ['tests/unit/scripts/test_fotmob_csv.py']

    v5, p5 = mod.select_tests(
        ['deploy/espn/README.md', 'docs/operations/unreferenced.md', '.local/tasks/x/findings.json'],
        avail,
        repo_root=tmp_path,
    )
    assert v5 == 'list'
    assert p5 == ['tests/unit/deploy/test_espn_doc_contract.py']


def test_ordered_path_tuples_importlib_and_syntax_error_resilience(tmp_path):
    """Cross-literal tokens must not synthesize fake paths; importlib & module bindings work."""
    _write(
        tmp_path,
        'tests/unit/scrapers/test_unrelated_literals.py',
        'A = "scrapers/espn/abc.py"\n'
        'B = "scrapers/understat/parsers.py"\n'
        'C = "scrapers/fbref/html_parser.py"\n',
    )
    _write(
        tmp_path,
        'tests/unit/dags/test_dynamic_import.py',
        'import importlib\n'
        'def test_dyn():\n'
        '    importlib.import_module("dags.dag_custom_flow")\n',
    )
    _write(
        tmp_path,
        'tests/unit/deploy/test_demo_contour_recipe.py',
        'def test_recipe():\n    assert True\n',
    )
    _write(
        tmp_path,
        'tests/unit/sql/test_family_silver_sql.py',
        'from pathlib import Path\n'
        'ROOT = Path(__file__).resolve().parents[3]\n'
        'SILVER = ROOT / "dags/sql/silver"\n'
        'TABLES = ("fotmob_players", "fotmob_transfers")\n'
        'EXACT = SILVER / "clubelo_ratings.sql"\n',
    )
    _write(
        tmp_path,
        'tests/unit/scripts/test_audit_silver_charter.py',
        'def test_charter():\n    assert True\n',
    )
    _write(
        tmp_path,
        'tests/unit/scrapers/test_broken_syntax.py',
        'def broken(:\n    pass\n',
    )
    _write(
        tmp_path,
        'tests/unit/deploy/test_parent_readme.py',
        'from pathlib import Path\n'
        'ROOT = Path(__file__).resolve().parents[3]\n'
        'AUTO = ROOT / "deploy" / "clubelo" / "auto_deliver.sh"\n'
        'README = AUTO.parent / "README.md"\n',
    )
    avail = mod.scan_available_tests(tmp_path)

    # AUTO.parent / "README.md" resolves deploy/clubelo/README.md
    v_parent, p_parent = mod.select_tests(
        ['deploy/clubelo/README.md'], avail, repo_root=tmp_path
    )
    assert v_parent == 'list'
    assert p_parent == ['tests/unit/deploy/test_parent_readme.py']

    # Cartesian combination scrapers/espn/html_parser.py must NOT match test_unrelated_literals.py
    v_cart, p_cart = mod.select_tests(
        ['scrapers/espn/html_parser.py'], avail, repo_root=tmp_path
    )
    assert v_cart == 'full'
    assert p_cart == [('scrapers/espn/html_parser.py', 'no-test-mapping')]

    # Dynamic importlib.import_module + contour_recipe inclusion for tested root DAG
    v_dag, p_dag = mod.select_tests(
        ['dags/dag_custom_flow.py'], avail, repo_root=tmp_path
    )
    assert v_dag == 'list'
    assert p_dag == [
        'tests/unit/dags/test_dynamic_import.py',
        'tests/unit/deploy/test_demo_contour_recipe.py',
    ]

    # Untested brand-new root DAG still escalates to FULL despite contour_recipe test existing
    v_untested_dag, p_untested_dag = mod.select_tests(
        ['dags/dag_untested_new.py'], avail, repo_root=tmp_path
    )
    assert v_untested_dag == 'full'
    assert p_untested_dag == [('dags/dag_untested_new.py', 'no-test-mapping')]

    # Family SQL table stems + module-level Path binding + Silver charter test inclusion
    v_sql1, p_sql1 = mod.select_tests(
        ['dags/sql/silver/fotmob_players.sql.j2'], avail, repo_root=tmp_path
    )
    assert v_sql1 == 'list'
    assert p_sql1 == [
        'tests/unit/scripts/test_audit_silver_charter.py',
        'tests/unit/sql/test_family_silver_sql.py',
    ]

    v_sql2, p_sql2 = mod.select_tests(
        ['dags/sql/silver/clubelo_ratings.sql'], avail, repo_root=tmp_path
    )
    assert v_sql2 == 'list'
    assert p_sql2 == [
        'tests/unit/scripts/test_audit_silver_charter.py',
        'tests/unit/sql/test_family_silver_sql.py',
    ]


def test_real_repo_root_no_self_match_and_shared_dags_utils_escalation():
    """Verify real REPO_ROOT behaviour for negative escalations, Silver SQL, and DAGs."""
    real_avail = mod.scan_available_tests(REPO_ROOT)

    for unmapped in (
        'scrapers/espn/new_module.py',
        'scrapers/espn/html_parser.py',
        'scrapers/whoscored/client.py',
        'scrapers/understat/policy.py',
        'docs/research/fotmob-scope/untested.csv',
    ):
        verdict, payload = mod.select_tests([unmapped], real_avail, repo_root=REPO_ROOT)
        assert verdict == 'full', f'{unmapped} unexpectedly returned {payload}'
        assert payload == [(unmapped, 'no-test-mapping')]

    for shared_util in (
        'dags/utils/default_args.py',
        'dags/utils/config.py',
        'dags/utils/alerts.py',
        'dags/utils/silver_tasks.py',
        'dags/utils/medallion_config.py',
    ):
        verdict, payload = mod.select_tests([shared_util], real_avail, repo_root=REPO_ROOT)
        assert verdict == 'full'
        assert payload == [(shared_util, 'dag-shared-utils')]

    v_fm_sql, p_fm_sql = mod.select_tests(
        ['dags/sql/silver/fotmob_players.sql.j2'], real_avail, repo_root=REPO_ROOT
    )
    assert v_fm_sql == 'list'
    assert 'tests/unit/sql/test_fotmob_entity_silver_sql.py' in p_fm_sql
    assert 'tests/unit/scripts/test_audit_silver_charter.py' in p_fm_sql
    assert 'tests/unit/dags/test_dag_collect_fotmob_players.py' not in p_fm_sql

    v_fb_ctrl, p_fb_ctrl = mod.select_tests(
        ['dags/dag_fbref_history_controller.py'], real_avail, repo_root=REPO_ROOT
    )
    assert v_fb_ctrl == 'list'
    assert 'tests/unit/dags/test_fbref_history_controller.py' in p_fb_ctrl
    assert 'tests/unit/deploy/test_sofascore_contour_recipe.py' in p_fb_ctrl

    v_ce_doc, p_ce_doc = mod.select_tests(
        ['deploy/clubelo/README.md'], real_avail, repo_root=REPO_ROOT
    )
    assert v_ce_doc == 'list'
    assert 'tests/unit/deploy/test_clubelo_delivery_script.py' in p_ce_doc
