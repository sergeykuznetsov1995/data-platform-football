from __future__ import annotations

import gzip
import json
from types import SimpleNamespace

import pytest

from dags.scripts import run_transfermarkt_core as cli
from scrapers.transfermarkt.client import ProxyFilterLeaseProvider


def test_report_writes_atomically_and_decompress_enforces_ceiling(tmp_path):
    compressed = gzip.compress(b"x" * 256)
    with pytest.raises(ValueError, match="Decompressed fixture exceeds"):
        cli._decompress_bounded(compressed, max_bytes=64)
    assert cli._decompress_bounded(compressed, max_bytes=512) == b"x" * 256

    from dataclasses import dataclass

    @dataclass
    class _DummyReport:
        outcomes: list
        dq: dict
        receipts: list

    @dataclass
    class _DummyPlan:
        league: str
        season: str

    out = tmp_path / "nested" / "report.json"
    cli._report(
        _DummyReport(outcomes=[], dq={"passed": True}, receipts=[]),
        _DummyPlan(league="GB1", season="2627"),
        out,
    )
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["dq"] == {"passed": True}
    assert list(out.parent.glob(".*tmp*")) == []


def test_build_live_client_wires_proxy_filter_lease_provider(monkeypatch):
    monkeypatch.setenv("TM_PROXY_CONTROL_URL", "http://transfermarkt_gw:8899")
    monkeypatch.setenv("TM_PROXY_CONTROL_TOKEN", "z" * 32)
    monkeypatch.delenv("TM_DAG_ID", raising=False)
    args = SimpleNamespace(cycle_id="cycle-live-1", scope_id="scope-live-1")
    client = cli._build_live_client(args)
    try:
        assert isinstance(client._lease_provider, ProxyFilterLeaseProvider)
        assert client._lease_metadata["dag_id"] == "dag_ingest_transfermarkt"
        assert client._lease_metadata["run_id"] == "cycle-live-1"
    finally:
        client.close()

    monkeypatch.setenv("TM_DAG_ID", "dag_backfill_transfermarkt")
    monkeypatch.setenv("TM_BACKFILL_PROXY_CONTROL_TOKEN", "b" * 32)
    backfill_client = cli._build_live_client(args)
    try:
        assert backfill_client._lease_metadata["dag_id"] == "dag_backfill_transfermarkt"
    finally:
        backfill_client.close()


def test_write_options_connection_factory_disables_tls_verify_for_self_signed_https(monkeypatch):
    import trino.dbapi

    calls = []

    def fake_connect(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(close=lambda: None, cursor=lambda: None)

    monkeypatch.setattr(trino.dbapi, "connect", fake_connect)
    monkeypatch.setenv("TRINO_HOST", "trino")
    monkeypatch.setenv("TRINO_PORT", "8443")
    monkeypatch.setenv("TRINO_USER", "src_transfermarkt")
    monkeypatch.setenv("TRINO_PASSWORD", "secret-pw")

    args = SimpleNamespace(write_bronze=True, trino_host=None, trino_port=None, trino_user=None)
    opts = cli._write_options(args)
    conn = opts["connection_factory"]()
    assert conn is not None
    assert len(calls) == 1
    assert calls[0]["http_scheme"] == "https"
    assert calls[0]["verify"] is False
    assert calls[0]["request_timeout"] == 300.0
    assert calls[0]["session_properties"] == {"enable_dynamic_filtering": "false"}
    assert calls[0]["max_attempts"] == 1

    calls.clear()
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    monkeypatch.setenv("TRINO_PORT", "8080")
    opts_http = cli._write_options(args)
    opts_http["connection_factory"]()
    assert len(calls) == 1
    assert calls[0]["http_scheme"] == "http"
    assert "verify" not in calls[0]
    assert calls[0]["request_timeout"] == 300.0
