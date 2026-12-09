"""Unit tests for dedicated FBref proxy safety parity helpers."""

from __future__ import annotations

import asyncio
import gzip
import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
FBREF_FILTER = ROOT / "scripts/fbref_proxy/filter_proxy.py"


def _load_fbref_filter():
    spec = importlib.util.spec_from_file_location("fbref_filter_safety_mod", FBREF_FILTER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_canonical_url_redacts_malformed_userinfo_and_query_secrets():
    mod = _load_fbref_filter()
    cleaned_bad_port = mod._canonical_url("http://user:s3cr3t@:bad/path?token=xyz")
    assert "user" not in cleaned_bad_port
    assert "s3cr3t" not in cleaned_bad_port
    assert "xyz" not in cleaned_bad_port
    assert "s3cr3t" not in mod._canonical_url("http://user:s3cr3t@")
    assert "xyz" not in mod._canonical_url("/relative?token=xyz&ok=1#frag")
    assert mod._canonical_url("/relative?token=xyz&ok=1#frag") == "/relative?token=[REDACTED]&ok=1"


def test_safe_accounting_exception_redacts_lease_and_control_secrets(monkeypatch):
    mod = _load_fbref_filter()
    monkeypatch.setattr(mod, "CONTROL_TOKEN", "ctrl-secret-token-value-1234")
    lease = mod.Lease(
        lease_id="lease-1",
        token="lease-secret-token-value-1234",
        upstream=("10.0.0.1", 1080, "upuser", "uppass-secret-9999"),
        dag_id="dag_ingest_fbref",
        run_id="r1",
        task_id="t1",
        canonical_url="https://fbref.com/en/",
        scope="s",
        source="fbref",
        max_bytes=1024,
        created_at=1_000_000.0,
        expires_at=9_999_999_999.0,
    )
    inner = RuntimeError("authorization: Bearer customtok http://u:p@proxy.local:8080")
    outer = OSError(
        "failed with lease-secret-token-value-1234 and ctrl-secret-token-value-1234 "
        "via uppass-secret-9999"
    )
    outer.__cause__ = inner
    rendered = mod._safe_accounting_exception(lease, outer)
    for secret in (
        "lease-secret-token-value-1234",
        "ctrl-secret-token-value-1234",
        "uppass-secret-9999",
        "u:p@",
        "customtok",
    ):
        assert secret not in rendered


def test_handle_refuses_200_connection_established_when_lease_expires_or_closes(monkeypatch):
    mod = _load_fbref_filter()

    class FakeLease:
        lease_id = "l-pre200"
        token = "tok" * 12
        upstream = ("127.0.0.1", 1080, "u", "p")
        dag_id = "dag_ingest_fbref"
        run_id = "run-1"
        task_id = "t-1"
        canonical_url = "https://fbref.com/en/"
        scope = "s"
        source = "fbref"
        closed = False
        expired = False
        usable = True
        budget_exceeded = False
        active_tunnels = 0
        reserved_bytes = 0
        tunnel_writers = set()
        current_endpoint = ""

    lease = FakeLease()

    class FakeClientReader:
        def __init__(self, lines):
            self._lines = list(lines)

        async def readline(self):
            return self._lines.pop(0) if self._lines else b""

    class FakeWriter:
        def __init__(self):
            self.payload = bytearray()
            self.closed = False

        def write(self, data):
            self.payload.extend(data)

        async def drain(self):
            pass

        def close(self):
            self.closed = True

    class FakeUpstreamReader:
        async def readline(self):
            return b"\r\n"

    srv_writer = FakeWriter()
    client_writer = FakeWriter()
    client_reader = FakeClientReader(
        [
            b"CONNECT fbref.com:443 HTTP/1.1\r\n",
            b"Host: fbref.com:443\r\n",
            b"Proxy-Authorization: Basic dTox\r\n",
            b"\r\n",
        ]
    )

    monkeypatch.setattr(mod, "_lease_from_proxy_authorization", lambda _auth: lease)
    monkeypatch.setattr(mod, "_lease_host_allowed", lambda _l, _h, _p: True)

    async def fake_open_tunnel(*_args, **_kwargs):
        lease.expired = True
        return FakeUpstreamReader(), srv_writer, b"HTTP/1.1 200 Connection established\r\n", []

    monkeypatch.setattr(mod, "_open_lease_upstream_tunnel", fake_open_tunnel)

    asyncio.run(mod.handle(client_reader, client_writer, mgr=object(), require_lease=True))
    assert b"200 Connection established" not in bytes(client_writer.payload)
    assert srv_writer.closed is True
    assert client_writer.closed is True
    assert lease.active_tunnels == 0


def test_repair_paid_ledger_append_truncates_partial_write_and_rotates_with_0600(
    tmp_path, monkeypatch
):
    mod = _load_fbref_filter()
    ledger = tmp_path / "paid_requests.jsonl"
    monkeypatch.setattr(mod, "LEDGER_PATH", str(ledger))
    monkeypatch.setattr(mod, "_PAID_LEDGER_PENDING_APPEND", None)
    monkeypatch.setattr(mod, "LEASES", {})

    today = datetime.now(timezone.utc)
    old_day = (today - timedelta(days=3)).isoformat()
    today_iso = today.isoformat()
    old_line = json.dumps(
        {
            "event_type": "bytes",
            "occurred_at": old_day,
            "bytes": 100,
            "direction": "down",
            "dag_id": "dag_ingest_fbref",
            "run_id": "old-run",
            "canonical_url": "https://fbref.com/en/",
            "source": "fbref",
        }
    )
    today_line = json.dumps(
        {
            "event_type": "bytes",
            "occurred_at": today_iso,
            "bytes": 250,
            "direction": "down",
            "dag_id": "dag_ingest_fbref",
            "run_id": "today-run",
            "canonical_url": "https://fbref.com/en/",
            "source": "fbref",
        }
    )
    ledger.write_text(f"{old_line}\n{today_line}\n", encoding="utf-8")

    # Simulate partial append failure rollback
    start_size = ledger.stat().st_size
    with ledger.open("ab") as fh:
        fh.write(b'{"partial":')
    mod._PAID_LEDGER_PENDING_APPEND = (start_size, b'{"event_type":"lease_closed"}\n')
    mod._repair_paid_ledger_append()
    assert mod._PAID_LEDGER_PENDING_APPEND is None
    lines_after_repair = ledger.read_text(encoding="utf-8").splitlines()
    assert json.loads(lines_after_repair[-1]) == {"event_type": "lease_closed"}

    # Forced rotation creates verified gz archive and keeps only compact recent totals with 0600
    monkeypatch.setenv("FBREF_LEDGER_MAX_BYTES", "1")
    rotated = mod._maybe_rotate_fbref_ledger(str(ledger), force=True)
    assert rotated is True
    assert (ledger.stat().st_mode & 0o777) == 0o600
    archives = list(tmp_path.glob("paid_requests.jsonl.*.gz"))
    assert len(archives) == 1
    with gzip.open(archives[0], "rt", encoding="utf-8") as gz:
        assert "old-run" in gz.read()
    compacted_lines = [json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines()]
    assert len(compacted_lines) == 1
    assert compacted_lines[0]["run_id"] == "today-run"
    assert compacted_lines[0]["bytes"] == 250
