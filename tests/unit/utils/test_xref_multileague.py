"""
Multi-league readiness tests for the xref path (prep, not rollout).

Covers:
* ``KNOWN_PAIRS_BY_LEAGUE`` structure + the flat ``KNOWN_PAIRS`` back-compat
  alias.
* ``run_resolver`` skip-gate: a league with no curated anchors must NOT raise
  ``ResolverError`` — the gate is skipped with a WARNING and the summary says
  ``'skipped'``.
* ``write_mode`` validation (``'rebuild' | 'replace_league'``).
* Alias ``competition_scope`` fan-out: an alias scoped to another league must
  not emit tuples for the APL.

The resolver run is exercised with every Trino touchpoint monkeypatched to
in-memory stubs — no docker / Trino needed.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DAGS_DIR = PROJECT_ROOT / "dags"
for p in (str(PROJECT_ROOT), str(DAGS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from utils import xref_player_resolver as xpr  # noqa: E402

rapidfuzz = pytest.importorskip("rapidfuzz")
unidecode = pytest.importorskip("unidecode")

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# KNOWN_PAIRS_BY_LEAGUE
# ---------------------------------------------------------------------------
class TestKnownPairsByLeague:
    def test_apl_anchors_present(self):
        assert 'ENG-Premier League' in xpr.KNOWN_PAIRS_BY_LEAGUE
        assert len(xpr.KNOWN_PAIRS_BY_LEAGUE['ENG-Premier League']) == 10

    def test_flat_alias_is_the_apl_set(self):
        """Back-compat: KNOWN_PAIRS is the APL entry (proto script + old
        tests refer to the flat tuple)."""
        assert xpr.KNOWN_PAIRS == xpr.KNOWN_PAIRS_BY_LEAGUE['ENG-Premier League']

    def test_verify_known_pairs_accepts_explicit_pairs(self):
        pairs = (('Some Player', 'fb_x1'),)
        rows = [
            {'canonical_id': 'fb_x1', 'source': s}
            for s in ('fbref', 'understat', 'whoscored')
        ]
        assert xpr._verify_known_pairs(rows, pairs=pairs) == (1, 1)
        # The default still evaluates the 10 APL anchors.
        assert xpr._verify_known_pairs(rows) == (0, 10)


# ---------------------------------------------------------------------------
# run_resolver: skip-gate + write_mode validation (Trino fully stubbed)
# ---------------------------------------------------------------------------
class _DummyConn:
    def close(self):
        pass


@pytest.fixture
def stubbed_resolver(monkeypatch):
    """Stub every Trino touchpoint of run_resolver to in-memory no-ops."""
    monkeypatch.setattr(xpr, '_get_trino_connection', lambda *a, **k: _DummyConn())
    for fetcher in (
        '_fetch_fbref_players', '_fetch_understat_players',
        '_fetch_whoscored_players',
        '_fetch_sofascore_players', '_fetch_transfermarkt_players',
        '_fetch_capology_players', '_fetch_sofifa_players',
        '_fetch_espn_players',
    ):
        monkeypatch.setattr(xpr, fetcher, lambda *a, **k: [])
    monkeypatch.setattr(xpr, '_fetch_dob_maps', lambda *a, **k: {})
    monkeypatch.setattr(xpr, '_build_nicknamer', lambda: None)
    return xpr


class TestRunResolverMultiLeague:
    def test_unknown_league_skips_gate_instead_of_failing(self, stubbed_resolver):
        """A league with no KNOWN_PAIRS_BY_LEAGUE entry must not raise
        ResolverError — the gate is skipped and reported as 'skipped'."""
        summary = stubbed_resolver.run_resolver(
            league='XX-Test League',
            seasons=[2425],
            drop_before_insert=False,   # smoke mode — no Iceberg writes
        )
        assert summary['known_pair_pass_rate'] == 'skipped'
        assert summary['known_pair_pass_rate_ext'] == 'skipped'

    def test_apl_empty_rows_still_fails_the_gate(self, stubbed_resolver):
        """The APL gate semantics are unchanged: with anchors configured and
        zero resolved rows, the hard gate raises."""
        with pytest.raises(xpr.ResolverError):
            stubbed_resolver.run_resolver(
                league='ENG-Premier League',
                seasons=[2425],
                drop_before_insert=False,
            )

    def test_invalid_write_mode_rejected(self, stubbed_resolver):
        with pytest.raises(ValueError):
            stubbed_resolver.run_resolver(
                league='XX-Test League',
                seasons=[2425],
                drop_before_insert=False,
                write_mode='truncate',
            )


# ---------------------------------------------------------------------------
# competition_scope fan-out
# ---------------------------------------------------------------------------
_SCOPED_ALIASES = """\
managers:
  - canonical_name: "Xabi Alonso"
    canonical_id: "xabi_alonso"
    aliases:
      transfermarkt: ["Alonso, Xabi"]
    competition_scope: ["ESP-La Liga"]

  - canonical_name: "Mikel Arteta"
    canonical_id: "mikel_arteta"
    aliases:
      transfermarkt: ["Arteta, Mikel"]
    competition_scope: ["ENG-Premier League"]
"""


def test_alias_scope_fans_out_only_to_scoped_league(tmp_path, monkeypatch):
    """An alias scoped to ESP-La Liga must NOT emit an ENG-Premier League
    tuple — the league column in the VALUES body does the scoping, so the
    SQL-side `a.league = <src>.league` JOIN never fires cross-league."""
    (tmp_path / "manager_aliases.yaml").write_text(
        _SCOPED_ALIASES, encoding="utf-8"
    )
    from utils import medallion_config as mc
    monkeypatch.setattr(mc, "CONFIG_DIR", tmp_path)
    mc.reset_cache()
    try:
        values = mc.get_manager_alias_sql_values(source=None)
        assert "('Alonso, Xabi', 'xabi_alonso', 'ESP-La Liga')" in values
        assert "('Arteta, Mikel', 'mikel_arteta', 'ENG-Premier League')" in values
        # No cross-league leakage in either direction.
        assert "('Alonso, Xabi', 'xabi_alonso', 'ENG-Premier League')" not in values
        assert "('Arteta, Mikel', 'mikel_arteta', 'ESP-La Liga')" not in values
    finally:
        mc.reset_cache()


# ---------------------------------------------------------------------------
# SGR-P1-04 / SGR-P1-05: Multi-league staged promotion & fail-closed DAG DQ
# ---------------------------------------------------------------------------
class TestMultiLeagueStagedPromotion:
    def test_promote_staged_resolver_tables_cold_start_and_swap(self, monkeypatch):
        executed = []

        def fake_execute(_conn, sql, fetch=False):
            s = sql.strip()
            executed.append(s)
            if fetch and "SELECT COUNT(*) FROM iceberg.silver.xref_player__stage_tok" in s:
                return [[120]]
            if fetch and "SELECT COUNT(*) FROM iceberg.silver.xref_player_review__stage_tok" in s:
                return [[4]]
            if fetch and s == "SELECT COUNT(*) FROM iceberg.silver.xref_player":
                # First probe is pre-swap shrink-guard check (table does not exist yet);
                # second probe is post-swap verification.
                if not any(q.startswith("CREATE OR REPLACE TABLE iceberg.silver.xref_player\n") for q in executed):
                    raise RuntimeError("TrinoUserError: TABLE_NOT_FOUND: Table does not exist")
                return [[120]]
            if fetch and s == "SELECT COUNT(*) FROM iceberg.silver.xref_player_review":
                return [[4]]
            return None

        monkeypatch.setattr(xpr, "_get_trino_connection", lambda *a, **k: _DummyConn())
        monkeypatch.setattr(xpr, "_execute", fake_execute)

        res = xpr.promote_staged_resolver_tables(
            stage_target="iceberg.silver.xref_player__stage_tok",
            target_table="iceberg.silver.xref_player",
            expected_rows=120,
            stage_review="iceberg.silver.xref_player_review__stage_tok",
            review_table="iceberg.silver.xref_player_review",
            expected_review_rows=4,
        )
        assert res == {
            "rows_promoted": 120,
            "review_promoted": 4,
            "previous_live_rows": 0,
        }

    def test_promote_staged_resolver_tables_shrink_guard_blocks_swap(self, monkeypatch):
        executed = []

        def fake_execute(_conn, sql, fetch=False):
            s = sql.strip()
            executed.append(s)
            if fetch and "xref_player__stage_tok" in s:
                return [[200]]
            if fetch and s == "SELECT COUNT(*) FROM iceberg.silver.xref_player":
                return [[1000]]  # 200 < 50% of 1000 -> shrink guard must abort
            return None

        monkeypatch.setattr(xpr, "_get_trino_connection", lambda *a, **k: _DummyConn())
        monkeypatch.setattr(xpr, "_execute", fake_execute)

        with pytest.raises(xpr.ResolverError, match="Shrink guard triggered"):
            xpr.promote_staged_resolver_tables(
                stage_target="iceberg.silver.xref_player__stage_tok",
                target_table="iceberg.silver.xref_player",
                expected_rows=200,
            )
        assert not any(
            q.startswith("CREATE OR REPLACE TABLE iceberg.silver.xref_player")
            for q in executed
        )

    def test_promote_staged_resolver_tables_rejects_empty_stage(self, monkeypatch):
        monkeypatch.setattr(xpr, "_get_trino_connection", lambda *a, **k: _DummyConn())
        monkeypatch.setattr(xpr, "_execute", lambda _c, _s, fetch=False: [[0]] if fetch else None)

        with pytest.raises(xpr.ResolverError, match="empty staged xref_player"):
            xpr.promote_staged_resolver_tables(
                stage_target="iceberg.silver.xref_player__stage_tok",
                target_table="iceberg.silver.xref_player",
                expected_rows=0,
            )

    @pytest.mark.parametrize(
        "exc",
        [
            RuntimeError("File s3://bronze/table_part/0001.parquet does not exist"),
            RuntimeError("Schema iceberg.silver does not exist"),
            type(
                "_TrinoStorageErr",
                (RuntimeError,),
                {"error_name": "HIVE_FILE_NOT_FOUND"},
            )("Table data file s3://silver/xref_player/part.parquet does not exist"),
        ],
    )
    def test_non_table_not_found_errors_never_bypass_shrink_guard(
        self, monkeypatch, exc
    ):
        assert xpr._is_table_not_found(exc) is False

        def fake_execute(_conn, sql, fetch=False):
            s = sql.strip()
            if fetch and "xref_player__stage_tok" in s:
                return [[10]]
            if fetch and s == "SELECT COUNT(*) FROM iceberg.silver.xref_player":
                raise exc
            return None

        monkeypatch.setattr(xpr, "_get_trino_connection", lambda *a, **k: _DummyConn())
        monkeypatch.setattr(xpr, "_execute", fake_execute)

        with pytest.raises(RuntimeError):
            xpr.promote_staged_resolver_tables(
                stage_target="iceberg.silver.xref_player__stage_tok",
                target_table="iceberg.silver.xref_player",
                expected_rows=10,
            )


@pytest.fixture
def xref_dag_module(monkeypatch):
    """Load dag_transform_xref with isolated Airflow stubs (cleaned on teardown)."""
    import importlib
    import types

    class _StubAirflowException(Exception):
        pass

    class _StubDAG:
        def __init__(self, *a, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _StubTaskGroup:
        def __init__(self, *a, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def __rshift__(self, other):
            return other

    class _StubOp:
        def __init__(self, *a, **kw):
            pass

        def __rshift__(self, other):
            return other

    if "airflow.exceptions" not in sys.modules:
        airflow_mod = types.ModuleType("airflow")
        airflow_mod.DAG = _StubDAG
        exc_mod = types.ModuleType("airflow.exceptions")
        exc_mod.AirflowException = _StubAirflowException
        ops_mod = types.ModuleType("airflow.operators")
        empty_mod = types.ModuleType("airflow.operators.empty")
        empty_mod.EmptyOperator = _StubOp
        py_mod = types.ModuleType("airflow.operators.python")
        py_mod.PythonOperator = _StubOp
        utils_mod = types.ModuleType("airflow.utils")
        tg_mod = types.ModuleType("airflow.utils.task_group")
        tg_mod.TaskGroup = _StubTaskGroup

        for name, mod in (
            ("airflow", airflow_mod),
            ("airflow.exceptions", exc_mod),
            ("airflow.operators", ops_mod),
            ("airflow.operators.empty", empty_mod),
            ("airflow.operators.python", py_mod),
            ("airflow.utils", utils_mod),
            ("airflow.utils.task_group", tg_mod),
        ):
            monkeypatch.setitem(sys.modules, name, mod)

    monkeypatch.delitem(sys.modules, "dag_transform_xref", raising=False)
    monkeypatch.delitem(sys.modules, "dags.dag_transform_xref", raising=False)
    mod = importlib.import_module("dag_transform_xref")
    yield mod
    sys.modules.pop("dag_transform_xref", None)
    sys.modules.pop("dags.dag_transform_xref", None)


class _DummyTI:
    def __init__(self):
        self.pushed = {}

    def xcom_push(self, key, value):
        self.pushed[key] = value


class TestDagTransformXrefStagingAndFailClosedDQ:
    def test_run_xref_player_stages_all_leagues_then_swaps_and_cleans_up(
        self, xref_dag_module, monkeypatch
    ):
        from utils import medallion_config as mc

        leagues = ["ENG-Premier League", "ESP-La Liga", "ITA-Serie A"]
        monkeypatch.setattr(mc, "get_in_scope_competitions", lambda: leagues)

        resolver_calls = []
        promote_calls = []
        cleanup_calls = []

        def fake_run_resolver(*, target_table, review_table, league, write_mode, **kw):
            resolver_calls.append((target_table, review_table, league, write_mode))
            return {
                "target_table": target_table,
                "review_table": review_table,
                "rows_inserted": 100,
                "review_inserted": 2,
            }

        def fake_promote(**kw):
            promote_calls.append(kw)
            return {"rows_promoted": kw["expected_rows"], "review_promoted": kw["expected_review_rows"]}

        def fake_cleanup(*tables):
            cleanup_calls.append(tables)

        monkeypatch.setattr(xpr, "run_resolver", fake_run_resolver)
        monkeypatch.setattr(xpr, "promote_staged_resolver_tables", fake_promote)
        monkeypatch.setattr(xpr, "cleanup_staged_resolver_tables", fake_cleanup)

        ti = _DummyTI()
        summaries = xref_dag_module._run_xref_player(ti=ti)

        assert len(resolver_calls) == 3
        stage_targets = {c[0] for c in resolver_calls}
        assert len(stage_targets) == 1
        stage_target = next(iter(stage_targets))
        assert stage_target.startswith("iceberg.silver.xref_player__stage_")
        assert [c[3] for c in resolver_calls] == [
            "rebuild",
            "replace_league",
            "replace_league",
        ]
        assert len(promote_calls) == 1
        assert promote_calls[0]["expected_rows"] == 300
        assert promote_calls[0]["expected_review_rows"] == 6
        assert promote_calls[0]["target_table"] == "iceberg.silver.xref_player"
        assert len(cleanup_calls) == 1
        assert stage_target in cleanup_calls[0]
        assert all(
            s["target_table"] == "iceberg.silver.xref_player"
            for s in summaries.values()
        )
        assert ti.pushed["resolver_summary"] == summaries

    def test_run_xref_player_mid_loop_failure_never_promotes_and_cleans_stage(
        self, xref_dag_module, monkeypatch
    ):
        from utils import medallion_config as mc

        leagues = ["ENG-Premier League", "ESP-La Liga", "ITA-Serie A"]
        monkeypatch.setattr(mc, "get_in_scope_competitions", lambda: leagues)

        promote_called = False
        cleanup_calls = []

        def fake_run_resolver(*, league, **kw):
            if league == "ITA-Serie A":
                raise xpr.ResolverError("Serie A regression gate failed")
            return {"rows_inserted": 100, "review_inserted": 0}

        def fake_promote(**kw):
            nonlocal promote_called
            promote_called = True

        monkeypatch.setattr(xpr, "run_resolver", fake_run_resolver)
        monkeypatch.setattr(xpr, "promote_staged_resolver_tables", fake_promote)
        monkeypatch.setattr(
            xpr, "cleanup_staged_resolver_tables", lambda *t: cleanup_calls.append(t)
        )

        with pytest.raises(xpr.ResolverError, match="Serie A"):
            xref_dag_module._run_xref_player(ti=_DummyTI())

        assert promote_called is False
        assert len(cleanup_calls) == 1
        assert cleanup_calls[0][0].startswith("iceberg.silver.xref_player__stage_")

    @pytest.mark.parametrize("failing_gate", ["orphan_rate", "freshness"])
    def test_validate_xref_crashed_error_gate_fails_closed(
        self, xref_dag_module, monkeypatch, failing_gate
    ):
        from airflow.exceptions import AirflowException
        from utils import alerts, data_quality as dq, xref_dq

        monkeypatch.setattr(dq, "run_checks", lambda *_a, **_kw: dq.RunReport())
        monkeypatch.setattr(alerts, "telegram_dq_summary", lambda *_a, **_kw: None)
        monkeypatch.setattr(
            xref_dq,
            "report_orphan_teams",
            lambda **_kw: {"total_orphans": 0, "per_source": {}, "rows": []},
        )
        monkeypatch.setattr(
            xref_dq,
            "evaluate_dob_conflicts",
            lambda: {"verdict": "OK", "conflicts": 0, "rows": []},
        )

        if failing_gate == "orphan_rate":
            def boom_orphan(**_kw):
                raise RuntimeError("Trino connection lost during orphan_rate")

            monkeypatch.setattr(xref_dq, "evaluate_orphan_rate_per_source", boom_orphan)
            monkeypatch.setattr(
                xref_dq,
                "evaluate_bronze_xref_freshness_gap",
                lambda: {"verdict": "OK", "xref_max_committed_at": None, "breaches": []},
            )
        else:
            monkeypatch.setattr(
                xref_dq,
                "evaluate_orphan_rate_per_source",
                lambda **_kw: {"verdict": "OK", "overall_pct": 0.0, "breaches": []},
            )

            def boom_freshness():
                raise RuntimeError("Trino snapshot query crashed")

            monkeypatch.setattr(
                xref_dq, "evaluate_bronze_xref_freshness_gap", boom_freshness
            )

        with pytest.raises(AirflowException, match="xref DQ failed"):
            xref_dag_module._validate_xref(ti=_DummyTI())
