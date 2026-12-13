"""Unit tests for ``dags/utils/clubelo_silver_tasks.py`` (#2044, epic #2040)."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

import utils.clubelo_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = REPO_ROOT / "configs" / "medallion" / "clubelo_silver" / "core_schema.yaml"


def _mock_conn(results_sequence):
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value = cursor
    cursor.fetchall.side_effect = list(results_sequence)
    return conn, cursor


def _healthy_bronze_rows():
    return [
        ("clubelo_club_rating_daily", 77303, 77303),
        ("clubelo_club", 2035, 2035),
        ("clubelo_club_elo_history", 180785, 180785),
        ("clubelo_club_match", 21708, 21708),
        ("clubelo_result", 3205, 3205),
        ("clubelo_fixture", 1450, 1450),
    ]


def _healthy_silver_rows():
    return [
        ("clubelo_club_rating_daily", 77303, 77303, 0),
        ("clubelo_club", 2035, 2035, 0),
        ("clubelo_club_elo_history", 180785, 180785, 0),
        ("clubelo_club_match", 21708, 21708, 0),
        ("clubelo_result", 3205, 3205, 0),
        ("clubelo_fixture", 1450, 1450, 0),
    ]


class TestCoreSchemaParity:
    def test_table_specs_match_core_schema_yaml(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared_tables = schema["tables"]

        spec_names = [spec.table_name for spec in mod.CLUBELO_SILVER_TABLES]
        assert spec_names == list(declared_tables.keys())
        assert len(spec_names) == 6

        for spec in mod.CLUBELO_SILVER_TABLES:
            table_cfg = declared_tables[spec.table_name]
            assert spec.natural_key == tuple(table_cfg["natural_key"])
            assert table_cfg["partitioning"] == []
            assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file


class TestCredentialsAndTransform:
    def test_missing_password_fails_closed(self, monkeypatch):
        monkeypatch.delenv("TRINO_SRC_CLUBELO_PASSWORD", raising=False)
        monkeypatch.setenv("TRINO_PASSWORD", "shared-airflow-secret")

        with pytest.raises(RuntimeError, match="TRINO_SRC_CLUBELO_PASSWORD"):
            mod.clubelo_silver_password()

    def test_empty_password_fails_closed(self, monkeypatch):
        monkeypatch.setenv("TRINO_SRC_CLUBELO_PASSWORD", "")

        with pytest.raises(RuntimeError, match="TRINO_SRC_CLUBELO_PASSWORD"):
            mod.clubelo_silver_password()

    def test_open_trino_connection_uses_https_src_clubelo_and_source_tag(self, monkeypatch):
        import trino

        monkeypatch.setenv("TRINO_SRC_CLUBELO_PASSWORD", "clubelo-secret")
        monkeypatch.setenv("TRINO_USER", "airflow")
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")
        monkeypatch.delenv("TRINO_PORT", raising=False)
        captured = {}
        fake_conn = MagicMock()

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return fake_conn

        monkeypatch.setattr(trino.dbapi, "connect", fake_connect)

        conn = mod._open_trino_connection()
        assert conn is fake_conn
        assert captured["user"] == "src_clubelo"
        assert captured["port"] == 8443
        assert captured["http_scheme"] == "https"
        assert captured["verify"] is False
        assert captured["source"] == "clubelo:silver"
        assert captured["session_properties"] == {"enable_dynamic_filtering": "false"}
        assert captured["auth"]._username == "src_clubelo"
        assert captured["auth"]._password == "clubelo-secret"

    def test_run_transform_uses_unpartitioned_runner_as_src_clubelo(self, monkeypatch):
        import os

        monkeypatch.setenv("TRINO_SRC_CLUBELO_PASSWORD", "clubelo-secret")
        monkeypatch.setenv("TRINO_USER", "airflow")
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")
        captured = {}
        seen_env = {}

        def fake_run_silver_transform(**kwargs):
            captured.update(kwargs)
            seen_env["TRINO_USER"] = os.environ.get("TRINO_USER")
            seen_env["TRINO_PASSWORD"] = os.environ.get("TRINO_PASSWORD")
            return {"table": "iceberg.silver.clubelo_club", "rows": 2035, "status": "success", "error": None}

        monkeypatch.setattr("utils.silver_tasks.run_silver_transform", fake_run_silver_transform)

        out = mod.run_clubelo_silver_transform(
            sql_file="dags/sql/silver/clubelo_club.sql",
            table_name="clubelo_club",
        )

        assert out["status"] == "success"
        # Global os.environ must NEVER be mutated during execution.
        assert seen_env == {"TRINO_USER": "airflow", "TRINO_PASSWORD": "shared-secret"}
        assert os.environ["TRINO_USER"] == "airflow"
        assert os.environ["TRINO_PASSWORD"] == "shared-secret"
        assert captured == {
            "sql_file": "dags/sql/silver/clubelo_club.sql",
            "table_name": "clubelo_club",
            "schema": "silver",
            "catalog": "iceberg",
            "partition_columns": [],
            "add_timestamp": True,
            "trino_user": "src_clubelo",
            "trino_password": "clubelo-secret",
            "trino_source": "clubelo:silver",
        }

    def test_run_transform_does_not_mutate_env_on_failure(self, monkeypatch):
        import os

        monkeypatch.setenv("TRINO_SRC_CLUBELO_PASSWORD", "clubelo-secret")
        monkeypatch.delenv("TRINO_USER", raising=False)
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")

        def boom(**kwargs):
            assert "TRINO_USER" not in os.environ
            assert os.environ["TRINO_PASSWORD"] == "shared-secret"
            assert kwargs["trino_user"] == "src_clubelo"
            assert kwargs["trino_password"] == "clubelo-secret"
            raise RuntimeError("boom")

        monkeypatch.setattr("utils.silver_tasks.run_silver_transform", boom)

        with pytest.raises(RuntimeError, match="boom"):
            mod.run_clubelo_silver_transform(
                sql_file="dags/sql/silver/clubelo_club.sql",
                table_name="clubelo_club",
            )

        assert "TRINO_USER" not in os.environ
        assert os.environ["TRINO_PASSWORD"] == "shared-secret"


class TestCheckBronzeReady:
    REF_DT = datetime(2026, 12, 8, 6, 15, tzinfo=timezone.utc)

    @staticmethod
    def _all_secondary_nonempty():
        return [
            ("clubelo_club_elo_history", True),
            ("clubelo_club_match", True),
            ("clubelo_result", True),
            ("clubelo_fixture", True),
        ]

    def _run_gate(
        self,
        monkeypatch,
        rows,
        *,
        secondary_rows=None,
        existing_silver_tables=None,
        active_silver_counts=None,
        bronze_recon_rows=None,
        params=None,
        ref_dt=REF_DT,
    ):
        seq = [
            rows,
            self._all_secondary_nonempty() if secondary_rows is None else secondary_rows,
            [] if existing_silver_tables is None else existing_silver_tables,
        ]
        if active_silver_counts is not None:
            seq.append(active_silver_counts)
        if bronze_recon_rows is not None:
            seq.append(bronze_recon_rows)
        conn, cursor = _mock_conn(seq)
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)
        ok = mod.check_bronze_ready(
            data_interval_end=ref_dt,
            params=params or {},
        )
        conn.close.assert_called_once()
        return ok, cursor

    def test_fresh_and_complete_passes(self, monkeypatch):
        ok, cursor = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1808), (date(2026, 12, 5), 1800)],
        )
        assert ok is True
        assert cursor.execute.call_count == 3
        assert "iceberg.bronze.clubelo_rank_snapshot" in cursor.execute.call_args_list[0][0][0]
        assert "iceberg.bronze.clubelo_fixture" in cursor.execute.call_args_list[1][0][0]
        assert "SHOW TABLES FROM iceberg.silver" in cursor.execute.call_args_list[2][0][0]

    @pytest.mark.parametrize(
        "shrunk_table, shrunk_count",
        [
            ("clubelo_club_elo_history", 170000),  # < 95% of 180785 (171745.75)
            ("clubelo_club_match", 20000),         # < 95% of 21708 (20622.6)
            ("clubelo_result", 3000),              # < 95% of 3205 (3044.75)
            ("clubelo_fixture", 1370),             # < 95% of 1450 (1377.5)
        ],
    )
    def test_secondary_table_shrink_below_95pct_of_active_silver_skips(
        self, monkeypatch, shrunk_table, shrunk_count
    ):
        existing = [(spec.table_name,) for spec in mod.CLUBELO_SILVER_TABLES]
        active_counts = [(name, cnt) for name, cnt, _ in _healthy_bronze_rows()]
        bronze_recon = [
            (name, shrunk_count if name == shrunk_table else exp, raw)
            for name, exp, raw in _healthy_bronze_rows()
        ]
        ok, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1808), (date(2026, 12, 5), 1800)],
            existing_silver_tables=existing,
            active_silver_counts=active_counts,
            bronze_recon_rows=bronze_recon,
        )
        assert ok is False

        # Explicit allow_row_shrink=True bypasses the active-Silver shrink guard.
        ok_override, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1808), (date(2026, 12, 5), 1800)],
            params={"allow_row_shrink": True},
        )
        assert ok_override is True

    def test_empty_secondary_bronze_source_skips(self, monkeypatch):
        secondary = self._all_secondary_nonempty()
        secondary[3] = ("clubelo_fixture", False)
        ok, cursor = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1808), (date(2026, 12, 5), 1800)],
            secondary_rows=secondary,
        )
        assert ok is False
        assert cursor.execute.call_count == 2

    def test_missing_secondary_bronze_source_row_skips(self, monkeypatch):
        secondary = self._all_secondary_nonempty()[:-1]
        ok, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1808), (date(2026, 12, 5), 1800)],
            secondary_rows=secondary,
        )
        assert ok is False

    def test_iso_string_dates_supported(self, monkeypatch):
        ok, _ = self._run_gate(
            monkeypatch,
            [("2026-12-08", 1800), ("2026-12-07", 1800)],
        )
        assert ok is True

    def test_single_date_bootstrap_passes_when_above_absolute_floor(self, monkeypatch):
        ok, _ = self._run_gate(monkeypatch, [(date(2026, 12, 8), 1741)])
        assert ok is True

    def test_empty_bronze_skips(self, monkeypatch):
        ok, _ = self._run_gate(monkeypatch, [])
        assert ok is False

    def test_stale_rating_date_skips(self, monkeypatch):
        ok, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 6), 1800), (date(2026, 12, 5), 1800)],
        )
        assert ok is False

    def test_force_rebuild_bypasses_staleness_only(self, monkeypatch):
        ok, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 1), 1800), (date(2026, 11, 30), 1800)],
            params={"force_rebuild": True},
        )
        assert ok is True

        # Completeness < 95% must still skip even when force_rebuild=True.
        ok_incomplete, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 1), 1700), (date(2026, 11, 30), 1800)],
            params={"force_rebuild": True},
        )
        assert ok_incomplete is False

    def test_incomplete_vs_previous_date_skips(self, monkeypatch):
        # 95% of 1800 = 1710; 1709 must skip, 1710 must pass.
        ok_below, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1709), (date(2026, 12, 5), 1800)],
        )
        assert ok_below is False

        ok_boundary, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1710), (date(2026, 12, 5), 1800)],
        )
        assert ok_boundary is True

    def test_below_absolute_floor_skips_even_when_matching_small_prev(self, monkeypatch):
        # 95% of 1741 = 1653.95 -> 1653 must skip even if prev was 1653.
        ok, _ = self._run_gate(
            monkeypatch,
            [(date(2026, 12, 7), 1653), (date(2026, 12, 5), 1653)],
        )
        assert ok is False

    def test_trino_error_propagates_and_closes_connection(self, monkeypatch):
        conn = MagicMock()
        cursor = MagicMock()
        cursor.execute.side_effect = RuntimeError("trino unavailable")
        conn.cursor.return_value = cursor
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)

        with pytest.raises(RuntimeError, match="trino unavailable"):
            mod.check_bronze_ready(data_interval_end=self.REF_DT)
        conn.close.assert_called_once()

    @pytest.mark.parametrize("bad_age", [-1, True, "1", 1.5])
    def test_invalid_max_rating_age_days_rejected(self, bad_age):
        with pytest.raises(ValueError, match="max_rating_age_days"):
            mod.check_bronze_ready(params={"max_rating_age_days": bad_age})


class TestReconcileSilverWithBronze:
    def _run_reconcile(self, monkeypatch, bronze_rows, silver_rows):
        conn, cursor = _mock_conn([bronze_rows, silver_rows])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)
        try:
            return mod.reconcile_silver_with_bronze(), cursor
        finally:
            conn.close.assert_called_once()

    def test_exact_six_table_parity_passes(self, monkeypatch):
        result, cursor = self._run_reconcile(
            monkeypatch, _healthy_bronze_rows(), _healthy_silver_rows()
        )
        assert result["status"] == "success"
        assert set(result["tables"]) == {t.table_name for t in mod.CLUBELO_SILVER_TABLES}
        assert result["tables"]["clubelo_club_rating_daily"]["silver_rows"] == 77303
        assert cursor.execute.call_count == 2

    def test_fenced_raw_delta_still_passes_when_silver_equals_expected(
        self, monkeypatch, caplog
    ):
        bronze = _healthy_bronze_rows()
        # Simulate 50 unfenced failed-batch rows in raw clubelo_club_elo_point
        bronze[2] = ("clubelo_club_elo_history", 180785, 180835)
        with caplog.at_level("INFO"):
            result, _ = self._run_reconcile(monkeypatch, bronze, _healthy_silver_rows())
        assert result["status"] == "success"
        assert result["tables"]["clubelo_club_elo_history"]["raw_bronze_rows"] == 180835
        assert result["tables"]["clubelo_club_elo_history"]["expected_bronze_rows"] == 180785
        assert "delta=50" in caplog.text

    def test_row_count_mismatch_fails(self, monkeypatch):
        silver = _healthy_silver_rows()
        silver[4] = ("clubelo_result", 3200, 3200, 0)
        with pytest.raises(Exception, match="clubelo_result: silver_rows=3200 != expected_bronze_rows=3205"):
            self._run_reconcile(monkeypatch, _healthy_bronze_rows(), silver)

    def test_zero_row_table_fails_even_if_bronze_also_zero(self, monkeypatch):
        bronze = _healthy_bronze_rows()
        silver = _healthy_silver_rows()
        bronze[5] = ("clubelo_fixture", 0, 0)
        silver[5] = ("clubelo_fixture", 0, 0, 0)
        with pytest.raises(Exception, match="clubelo_fixture: silver has 0 rows"):
            self._run_reconcile(monkeypatch, bronze, silver)

    def test_duplicate_natural_key_fails(self, monkeypatch):
        silver = _healthy_silver_rows()
        silver[0] = ("clubelo_club_rating_daily", 77303, 77302, 0)
        with pytest.raises(Exception, match="duplicate natural keys"):
            self._run_reconcile(monkeypatch, _healthy_bronze_rows(), silver)

    def test_null_key_or_silver_timestamp_fails(self, monkeypatch):
        silver = _healthy_silver_rows()
        silver[1] = ("clubelo_club", 2035, 2035, 3)
        with pytest.raises(Exception, match="3 row\\(s\\) with NULL natural key or _silver_created_at"):
            self._run_reconcile(monkeypatch, _healthy_bronze_rows(), silver)

    def test_missing_table_from_result_fails(self, monkeypatch):
        silver = _healthy_silver_rows()[:-1]
        with pytest.raises(Exception, match="clubelo_fixture: missing from silver"):
            self._run_reconcile(monkeypatch, _healthy_bronze_rows(), silver)

    def test_reconciliation_sql_covers_manifest_fencing_and_all_six_tables(self):
        bronze_sql = mod.build_bronze_reconciliation_sql()
        silver_sql = mod.build_silver_reconciliation_sql()

        assert "manifest_done" in bronze_sql
        assert "manifest_latest" in bronze_sql
        assert "status = 'done'" in bronze_sql
        for spec in mod.CLUBELO_SILVER_TABLES:
            assert f"'{spec.table_name}'" in bronze_sql
            assert f"iceberg.silver.{spec.table_name}" in silver_sql
        assert "COUNT(DISTINCT club_key)" in silver_sql
        assert "COUNT(DISTINCT ROW(rating_date, club_key))" in silver_sql
        assert "_silver_created_at IS NULL" in silver_sql

    @pytest.mark.parametrize(
        "shrunk_idx, shrunk_table, shrunk_rows, active_rows",
        [
            (2, "clubelo_club_elo_history", 170000, 180785),
            (3, "clubelo_club_match", 20500, 21708),
            (4, "clubelo_result", 3000, 3205),
            (5, "clubelo_fixture", 1350, 1450),
        ],
    )
    def test_reconcile_rejects_shrink_against_active_silver_baseline_unless_overridden(
        self, monkeypatch, shrunk_idx, shrunk_table, shrunk_rows, active_rows
    ):
        bronze = _healthy_bronze_rows()
        silver = _healthy_silver_rows()
        bronze[shrunk_idx] = (shrunk_table, shrunk_rows, shrunk_rows)
        silver[shrunk_idx] = (shrunk_table, shrunk_rows, shrunk_rows, 0)
        baseline = {name: cnt for name, cnt, _ in _healthy_bronze_rows()}
        baseline[shrunk_table] = active_rows

        conn, _ = _mock_conn([bronze, silver])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)
        with pytest.raises(Exception, match=f"{shrunk_table}: rows={shrunk_rows} < 95%"):
            mod.reconcile_silver_with_bronze(active_silver_rows=baseline)

        conn2, _ = _mock_conn([bronze, silver])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn2)
        res = mod.reconcile_silver_with_bronze(
            active_silver_rows=baseline,
            allow_row_shrink=True,
        )
        assert res["status"] == "success"
