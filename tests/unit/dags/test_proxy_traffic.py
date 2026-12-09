"""Unit tests for residential-proxy traffic reporting (issue #789)."""

import importlib

import pytest


class TestHostOf:
    @pytest.mark.unit
    def test_host_from_host_path(self):
        from dags.utils.proxy_traffic import _host_of

        assert _host_of("fbref.com/en/comps/9") == "fbref.com"

    @pytest.mark.unit
    def test_host_from_full_url(self):
        from dags.utils.proxy_traffic import _host_of

        assert _host_of("https://cdn.fbref.com/a/b.js") == "cdn.fbref.com"

    @pytest.mark.unit
    def test_empty(self):
        from dags.utils.proxy_traffic import _host_of

        assert _host_of("") == ""


class TestSummarizeResultTraffic:
    @pytest.mark.unit
    def test_raw_decoded_bytes_override_rounded_mb(self):
        from dags.utils.proxy_traffic import summarize_result_traffic

        summary = summarize_result_traffic("transfermarkt", {
            "telemetry_available": True,
            "decoded_response_body_bytes": 10 * 1024 * 1024 + 1,
            "decoded_response_body_mb": 10.0,
        })

        assert summary["decoded_response_body_bytes"] == 10 * 1024 * 1024 + 1
        assert summary["decoded_bytes_authoritative"] is True
        assert summary["decoded_response_body_mb"] > 10.0

    @pytest.mark.unit
    def test_reads_tls_proxy_response_mb(self):
        from dags.utils.proxy_traffic import summarize_result_traffic

        summary = summarize_result_traffic("transfermarkt", {
            "proxy_response_mb": 12.3,
            "top_traffic_urls": [{"url": "transfermarkt.us", "mb": 12.3}],
        })

        assert summary["source"] == "transfermarkt"
        assert summary["total_mb"] == pytest.approx(12.3)
        assert summary["decoded_bytes_authoritative"] is False
        assert summary["top_domains"][0]["host"] == "transfermarkt.us"

    @pytest.mark.unit
    def test_reads_flaresolverr_fs_response_mb(self):
        from dags.utils.proxy_traffic import summarize_result_traffic

        summary = summarize_result_traffic("sofifa", {"fs_response_mb": 0.0})

        assert summary["total_mb"] == 0.0
        assert summary["top_domains"] == []


class TestLogTrafficSummary:
    @pytest.mark.unit
    def test_emits_proxy_traffic_line(self, caplog):
        import logging

        from dags.utils.proxy_traffic import log_traffic_summary

        with caplog.at_level(logging.INFO):
            log_traffic_summary({
                "source": "fbref", "total_mb": 4.96,
                "top_domains": [{"host": "fbref.com", "mb": 3.1}],
            })

        assert "PROXY_TRAFFIC source=fbref" in caplog.text
        assert "fbref.com 3.1 MB" in caplog.text


# --------------------------------------------------------------------------
# Phase 2 (#789): ops-table persist + daily rollup.
# These lazily ``from utils.silver_tasks import …`` — we inject a fake module
# so the logic is testable without a real Trino.
# --------------------------------------------------------------------------


@pytest.fixture
def fake_silver(monkeypatch):
    """Inject a fake ``utils.silver_tasks`` capturing executed SQL."""
    import sys
    import types

    mod = types.ModuleType("utils.silver_tasks")
    state = {"executed": [], "rows": [], "closed": False}

    def _execute(conn, sql, fetch=False):
        state["executed"].append(sql)
        return list(state["rows"]) if fetch else None

    class _Conn:
        def close(self):
            state["closed"] = True

    mod._execute = _execute
    mod._get_trino_connection = lambda: _Conn()
    monkeypatch.setitem(sys.modules, "utils.silver_tasks", mod)
    return state


class TestSqlStr:
    @pytest.mark.unit
    def test_escapes_single_quotes(self):
        from dags.utils.proxy_traffic import _sql_str

        assert _sql_str("O'Brien") == "'O''Brien'"

    @pytest.mark.unit
    def test_none_is_empty_literal(self):
        from dags.utils.proxy_traffic import _sql_str

        assert _sql_str(None) == "''"


class TestEnsureOpsTable:
    @pytest.mark.unit
    def test_creates_schema_then_table(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")

        pt.ensure_ops_table(object())

        joined = " | ".join(fake_silver["executed"])
        assert "CREATE SCHEMA IF NOT EXISTS iceberg.ops" in joined
        assert "CREATE TABLE IF NOT EXISTS iceberg.ops.proxy_traffic_runs" in joined


class TestRecordTrafficRun:
    @pytest.mark.unit
    def test_inserts_one_row_and_closes_own_conn(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")

        ok = pt.record_traffic_run(
            {"source": "fbref", "total_mb": 4.96,
             "top_domains": [{"host": "fbref.com", "mb": 3.1}]},
            dag_run_id="scheduled__2026-06-24",
        )

        assert ok is True
        inserts = [s for s in fake_silver["executed"] if s.startswith("INSERT INTO")]
        assert len(inserts) == 1
        sql = inserts[0]
        assert "iceberg.ops.proxy_traffic_runs" in sql
        assert "'fbref'" in sql
        assert "'scheduled__2026-06-24'" in sql
        assert "4.96" in sql
        assert "fbref.com=3.1" in sql
        # Opened its own connection → must close it.
        assert fake_silver["closed"] is True

    @pytest.mark.unit
    def test_reuses_passed_conn_without_closing(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")

        ok = pt.record_traffic_run(
            {"source": "capology", "total_mb": 1.0, "top_domains": []},
            conn=object(),
        )

        assert ok is True
        # A caller-owned connection must NOT be closed by record_traffic_run.
        assert fake_silver["closed"] is False

    @pytest.mark.unit
    def test_persists_authoritative_decoded_bytes(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")
        summary = pt.summarize_result_traffic("transfermarkt", {
            "telemetry_available": True,
            "decoded_response_body_bytes": 10485761,
            "decoded_response_body_mb": 10.0,
        })

        assert pt.record_traffic_run(summary, conn=object()) is True

        inserts = [
            sql for sql in fake_silver["executed"]
            if sql.startswith("INSERT INTO")
        ]
        assert len(inserts) == 1
        assert "decoded_response_body_bytes" in inserts[0]
        assert "10485761" in inserts[0]

    @pytest.mark.unit
    def test_persists_provider_metered_bytes_when_present(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")
        metered = pt.summarize_result_traffic("transfermarkt", {
            "telemetry_available": True,
            "decoded_response_body_bytes": 1000,
            "provider_metered_bytes": 7777,
        })
        unmetered = pt.summarize_result_traffic("fbref", {
            "telemetry_available": True,
            "decoded_response_body_bytes": 1000,
        })

        assert metered["provider_metered_bytes"] == 7777
        assert unmetered["provider_metered_bytes"] is None
        assert pt.record_traffic_run(metered, conn=object()) is True
        assert pt.record_traffic_run(unmetered, conn=object()) is True

        executed = fake_silver["executed"]
        assert any(
            "ADD COLUMN IF NOT EXISTS provider_metered_bytes bigint" in sql
            for sql in executed
        )
        inserts = [sql for sql in executed if sql.startswith("INSERT INTO")]
        assert all(
            "estimated_wire_response_mb, provider_metered_bytes) VALUES" in sql
            for sql in inserts
        )
        assert inserts[0].endswith(", 7777)")
        assert inserts[1].endswith(", NULL)")

    @pytest.mark.unit
    def test_replace_existing_is_retry_idempotent(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")

        ok = pt.record_traffic_run(
            {"source": "fbref", "total_mb": 2.5, "top_domains": []},
            dag_run_id="manual__bounded-canary",
            replace_existing=True,
        )

        assert ok is True
        deletes = [
            sql
            for sql in fake_silver["executed"]
            if sql.startswith("DELETE FROM")
        ]
        assert len(deletes) == 1
        assert "source = 'fbref'" in deletes[0]
        assert "dag_run_id = 'manual__bounded-canary'" in deletes[0]

    @pytest.mark.unit
    def test_persists_metered_only_sofascore_summary_without_decoded_bytes(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")
        summary = pt.summarize_result_traffic("sofascore", {
            "paid_proxy_bytes": 2 * 1024 * 1024,
        })

        assert summary["provider_metered_bytes"] == 2 * 1024 * 1024
        assert summary["decoded_bytes_authoritative"] is False
        assert pt.record_traffic_run(summary, dag_run_id="scheduled__2026-12-08", conn=object()) is True

        inserts = [sql for sql in fake_silver["executed"] if sql.startswith("INSERT INTO")]
        assert len(inserts) == 1
        assert "2.0" in inserts[0]
        assert inserts[0].endswith(", 2097152)")

    @pytest.mark.unit
    def test_reads_provider_total_bytes_alias_and_rejects_empty_telemetry(self, fake_silver):
        pt = importlib.import_module("utils.proxy_traffic")
        s_alias = pt.summarize_result_traffic("sofascore", {"provider_total_bytes": 4096})
        assert s_alias["provider_metered_bytes"] == 4096
        assert pt.record_traffic_run(s_alias, conn=object()) is True

        empty = pt.summarize_result_traffic("sofascore", {})
        assert empty["provider_metered_bytes"] is None
        assert empty["telemetry_available"] is False
        assert pt.record_traffic_run(empty, conn=object()) is False

    @pytest.mark.unit
    def test_never_raises_returns_false(self, fake_silver):
        import sys

        def _boom(conn, sql, fetch=False):
            raise RuntimeError("trino down")

        sys.modules["utils.silver_tasks"]._execute = _boom
        pt = importlib.import_module("utils.proxy_traffic")

        assert pt.record_traffic_run({"source": "fbref", "total_mb": 1.0}) is False


class TestDailyRollup:
    @pytest.mark.unit
    def test_rolls_up_per_source_and_formats_report(self, fake_silver):
        fake_silver["rows"] = [
            ("fbref", 900.0, 3, None, 3), ("transfermarkt", 300.0, 4, 1200.5, 0),
        ]
        pt = importlib.import_module("utils.proxy_traffic")

        out = pt.daily_rollup(object())

        assert out["total_mb"] == pytest.approx(1200.0)
        assert out["by_source"][0] == {
            "source": "fbref", "mb": 900.0, "gb": round(900.0 / 1024, 3), "runs": 3,
            "paid_mb": None, "unbilled_runs": 3,
        }
        assert out["by_source"][1]["paid_mb"] == 1200.5
        assert "fbref" in out["report"] and "GB" in out["report"]
        # #1388: provider-billed bytes next to decoded ones, only when metered.
        assert "transfermarkt 0.293 GB (оплачено 1200.5 МиБ)" in out["report"]
        assert "fbref 0.879 GB," in out["report"]
        assert out["total_paid_mb"] == 1200.5
        assert out["paid_complete"] is True
        # Never-metered fbref is not "missing billing" noise (#1388 review).
        assert out["unbilled_sources"] == []
        assert "без данных биллинга" not in out["report"]
        assert out["report"].startswith(
            "вчера прокси: распаковано 1.172 GB (1200.0 MB); "
            "оплачено провайдеру 1200.5 МиБ (transfermarkt): "
        )
        assert any(
            "sum(CAST(provider_metered_bytes AS double)" in s
            for s in fake_silver["executed"]
            if s.startswith("SELECT source")
        )
        assert any("GROUP BY source" in s for s in fake_silver["executed"])
        assert any(
            "decoded_response_body_bytes" in s
            for s in fake_silver["executed"]
            if s.startswith("SELECT source")
        )

    @pytest.mark.unit
    def test_partly_billed_source_is_marked_incomplete(self, fake_silver):
        # Two TM runs yesterday, only one of them metered: sum() skips the
        # NULL row, so the paid total must be flagged as incomplete.
        fake_silver["rows"] = [("transfermarkt", 300.0, 2, 150.0, 1)]
        pt = importlib.import_module("utils.proxy_traffic")

        out = pt.daily_rollup(object())

        assert out["total_paid_mb"] == 150.0
        assert out["paid_complete"] is False
        assert out["unbilled_sources"] == ["transfermarkt"]
        assert "оплачено провайдеру 150.0 МиБ (итог неполный)" in out["report"]
        assert "без данных биллинга: transfermarkt (1 из 2 прогонов)" in out["report"]
        assert "неполно: 1 из 2 прогонов без биллинга" in out["report"]
        assert any(
            "count_if(provider_metered_bytes IS NULL)" in s
            for s in fake_silver["executed"]
            if s.startswith("SELECT source")
        )

    @pytest.mark.unit
    def test_empty_is_zero_not_error(self, fake_silver):
        fake_silver["rows"] = []
        pt = importlib.import_module("utils.proxy_traffic")

        out = pt.daily_rollup(object())

        assert out["total_mb"] == 0.0
        assert out["total_paid_mb"] is None
        assert "оплаченных байт нет" in out["report"]
        assert out["by_source"] == []
        assert "—" in out["report"]


class TestUtcGatewayAndRollupSeparation:
    @pytest.mark.unit
    def test_record_traffic_run_persists_gateway_id_and_utc_timestamp(
        self, fake_silver
    ):
        pt = importlib.import_module("utils.proxy_traffic")
        summary = pt.summarize_result_traffic(
            "sofascore",
            {
                "paid_proxy_bytes": 1024,
                "gateway_id": "sofascore_gw_history",
            },
        )
        assert summary["gateway_id"] == "sofascore_gw_history"
        assert pt.record_traffic_run(summary, dag_run_id="run-1", conn=object()) is True
        executed = fake_silver["executed"]
        assert any("ADD COLUMN IF NOT EXISTS gateway_id varchar" in sql for sql in executed)
        inserts = [sql for sql in executed if sql.startswith("INSERT INTO")]
        assert len(inserts) == 1
        assert "gateway_id" in inserts[0]
        assert "'sofascore_gw_history'" in inserts[0]

    @pytest.mark.unit
    def test_daily_rollup_sql_separates_metered_only_rows_from_decoded_mb(
        self, fake_silver
    ):
        pt = importlib.import_module("utils.proxy_traffic")
        pt.daily_rollup(object())
        select_sql = [s for s in fake_silver["executed"] if s.startswith("SELECT source")][0]
        assert "CASE WHEN provider_metered_bytes IS NOT NULL AND decoded_response_body_mb IS NULL THEN 0.0 ELSE total_mb END" in select_sql
