"""Real LocalRawStore + SqlCatalog tests for scrapers.base.raw_pipeline."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.raw_pipeline import (
    FetchedResponse,
    LocalRawStore,
    PlanItem,
    ReplayEntry,
    TableBatch,
    run_collect,
    run_replay,
    verify_replay_parity,
)


def _catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "test_pipeline",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    return factory


_BRONZE_SCHEMA = pa.schema(
    [
        pa.field("scope_key", pa.string(), nullable=True),
        pa.field("entity_id", pa.string(), nullable=True),
        pa.field("value", pa.int64(), nullable=True),
        pa.field("raw_capture_id", pa.string(), nullable=True),
    ]
)


class _StubTransport:
    def __init__(self, payloads: dict[str, bytes]) -> None:
        self.payloads = payloads
        self.calls: list[str] = []

    def fetch(self, item: PlanItem):
        self.calls.append(item.item_id)
        return (
            FetchedResponse(
                url=item.url,
                status_code=200,
                body=self.payloads[item.item_id],
                headers={"content-type": "application/json"},
                fetched_at="2026-12-18T10:00:00.000000+00:00",
                content_type="application/json",
            ),
        )


class _JsonParser:
    def __init__(self, *, fail_on: set[str] | None = None) -> None:
        self.fail_on = fail_on or set()

    def parse(self, item: PlanItem, raw_records):
        if item.item_id in self.fail_on:
            raise ValueError(f"broken layout for {item.item_id}")
        rows = []
        for rec in raw_records:
            doc = json.loads(rec.body.decode("utf-8"))
            for entry in doc["rows"]:
                rows.append(
                    {
                        "scope_key": item.item_id,
                        "entity_id": entry["id"],
                        "value": int(entry["value"]),
                        "raw_capture_id": rec.capture_id,
                    }
                )
        return (
            TableBatch(
                spec=WriteSpec(
                    database="bronze",
                    table="demo_entities",
                    mode="replace_scope",
                    natural_key=("scope_key", "entity_id"),
                    scope_filter={"scope_key": item.item_id},
                    source="demo",
                    batch_id=f"batch-{item.item_id}",
                ),
                rows=tuple(rows),
            ),
        )


@pytest.mark.unit
def test_raw_first_persists_raw_when_parser_fails_and_replays_without_network(tmp_path):
    raw_store = LocalRawStore(tmp_path / "raw")
    writer = PyIcebergBronzeWriter(catalog_factory=_catalog_factory(tmp_path))
    writer.ensure_table("bronze", "demo_entities", _BRONZE_SCHEMA)

    item = PlanItem(
        item_id="scope-1",
        endpoint="demo",
        url="https://example.invalid/scope-1",
        scope={"scope_key": "scope-1"},
    )
    payload = json.dumps({"rows": [{"id": "a", "value": 10}, {"id": "b", "value": 20}]}).encode("utf-8")
    transport = _StubTransport({"scope-1": payload})

    # Step 1: parser fails -> raw capture MUST still be saved; Bronze MUST remain empty
    fail_report = run_collect(
        [item],
        transport=transport,
        raw_store=raw_store,
        parser=_JsonParser(fail_on={"scope-1"}),
        writer=writer,
    )
    assert fail_report.failed == 1
    assert fail_report.raw_saved == 1
    assert fail_report.items[0].status == "raw_only_error"
    assert len(fail_report.items[0].capture_ids) == 1
    assert writer.scan_table("bronze", "demo_entities").num_rows == 0

    capture_id = fail_report.items[0].capture_ids[0]
    assert raw_store.load(capture_id).body == payload

    # Step 2: fixed parser replays from raw with ZERO network calls
    fixed_parser = _JsonParser()
    replay_report = run_replay(
        [ReplayEntry(item=item, capture_ids=(capture_id,))],
        raw_store=raw_store,
        parser=fixed_parser,
        writer=writer,
        report_path=tmp_path / "replay-report.json",
    )
    assert replay_report.failed == 0
    assert replay_report.fetched == 0
    assert replay_report.committed_tables == 1
    assert transport.calls == ["scope-1"]  # never called again
    assert (tmp_path / "replay-report.json").exists()

    written = writer.scan_table("bronze", "demo_entities").to_pylist()
    assert [(r["entity_id"], r["value"]) for r in sorted(written, key=lambda x: x["entity_id"])] == [
        ("a", 10),
        ("b", 20),
    ]

    # Step 3: second replay is idempotent no-op and passes parity check
    replay_again = run_replay(
        [ReplayEntry(item=item, capture_ids=(capture_id,))],
        raw_store=raw_store,
        parser=fixed_parser,
        writer=writer,
    )
    assert replay_again.items[0].status == "skipped_idempotent"
    raw_recs = (raw_store.load(capture_id),)
    parity = verify_replay_parity(
        fixed_parser.parse(item, raw_recs),
        fixed_parser.parse(item, raw_recs),
    )
    assert parity == {"iceberg.bronze.demo_entities": {"count": 2, "natural_keys": 2}}


@pytest.mark.unit
def test_local_raw_store_rejects_corrupt_sha_and_oversized_gzip(tmp_path):
    store = LocalRawStore(tmp_path / "raw", max_gzip_bytes=32)
    item = PlanItem(item_id="s1", endpoint="demo", url="https://example.invalid/1", scope={})
    rec = store.save(
        item,
        FetchedResponse(
            url="https://example.invalid/1",
            status_code=200,
            body=b"hello-raw-world",
            headers={},
            fetched_at="2026-12-18T10:00:00.000000+00:00",
        ),
    )

    # Corrupt blob triggers sha256 mismatch in RawRecord
    blob_path = tmp_path / "raw" / "blobs" / f"{rec.body_sha256}.gz"
    blob_path.write_bytes(gzip.compress(b"tampered"))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        store.load(rec.capture_id)

    # Oversized gzip triggers bounded decompression error
    blob_path.write_bytes(gzip.compress(b"x" * 100))
    with pytest.raises(ValueError, match="exceeds limit"):
        store.load(rec.capture_id)


@pytest.mark.unit
def test_raw_store_failure_and_empty_batches_reporting(tmp_path):
    writer = PyIcebergBronzeWriter(catalog_factory=_catalog_factory(tmp_path))
    item = PlanItem(item_id="s1", endpoint="demo", url="https://example.invalid/1", scope={"scope_key": "s1"})
    transport = _StubTransport({"s1": b'{"rows":[]}'})

    class _FailingStore:
        def save(self, *_args, **_kwargs):
            raise OSError("disk full")

        def load(self, *_args, **_kwargs):
            raise NotImplementedError

    err_report = run_collect(
        [item],
        transport=transport,
        raw_store=_FailingStore(),
        parser=_JsonParser(),
        writer=writer,
    )
    assert err_report.failed == 1
    assert err_report.fetched == 1
    assert err_report.raw_saved == 0
    assert err_report.parsed == 0
    assert err_report.items[0].status == "raw_store_error"

    class _EmptyParser:
        def parse(self, _item, _raw_records):
            return ()

    empty_report = run_collect(
        [item],
        transport=transport,
        raw_store=LocalRawStore(tmp_path / "raw2"),
        parser=_EmptyParser(),
        writer=writer,
    )
    assert empty_report.failed == 0
    assert empty_report.parsed == 1
    assert empty_report.items[0].status == "skipped_idempotent"


@pytest.mark.unit
def test_local_raw_store_save_uses_fsync_dir(tmp_path, monkeypatch):
    import scrapers.base.raw_pipeline as raw_pipeline_mod

    bytes_calls: list[dict] = []
    json_calls: list[dict] = []
    orig_bytes = raw_pipeline_mod.atomic_write_bytes
    orig_json = raw_pipeline_mod.atomic_write_json

    def _bytes(path, data, **kwargs):
        bytes_calls.append(kwargs)
        return orig_bytes(path, data, **kwargs)

    def _json(path, payload, **kwargs):
        json_calls.append(kwargs)
        return orig_json(path, payload, **kwargs)

    monkeypatch.setattr(raw_pipeline_mod, "atomic_write_bytes", _bytes)
    monkeypatch.setattr(raw_pipeline_mod, "atomic_write_json", _json)

    store = LocalRawStore(tmp_path / "raw")
    item = PlanItem(item_id="s1", endpoint="demo", url="https://example.invalid/1", scope={})
    store.save(
        item,
        FetchedResponse(
            url="https://example.invalid/1",
            status_code=200,
            body=b"durability-check",
            headers={},
            fetched_at="2026-12-18T10:00:00.000000+00:00",
        ),
    )

    assert len(bytes_calls) == 1 and bytes_calls[0].get("fsync_dir") is True
    assert len(json_calls) == 1 and json_calls[0].get("fsync_dir") is True
