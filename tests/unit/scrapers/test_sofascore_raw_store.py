from __future__ import annotations

import gzip
import json
from unittest.mock import patch

import pytest
from pyarrow import fs

from scrapers.sofascore.raw_store import (
    PayloadTarget,
    RawPayloadCorrupt,
    RawPayloadSchemaError,
    RawPayloadStore,
)


def _store(tmp_path):
    return RawPayloadStore(fs.LocalFileSystem(), str(tmp_path / "raw"))


def _target(**overrides):
    values = {
        "source_tournament_id": "17",
        "source_season_id": "76986",
        "target_type": "event",
        "target_id": "14025003",
        "endpoint": "lineups",
        "freshness_key": "finished-v1",
    }
    values.update(overrides)
    return PayloadTarget(**values)


def test_exact_bytes_round_trip_is_content_addressed_and_deterministic(tmp_path):
    store = _store(tmp_path)
    body = b'{ "players": [1, 2], "unicode": "\\u00e9" }\n'
    first = store.store_bytes(
        _target(),
        body,
        request_url="https://www.sofascore.com/api/v1/event/14025003/lineups",
        http_status=200,
        response_headers={"Content-Type": "application/json", "ETag": "abc"},
        fetched_at="2026-07-11T00:00:00+00:00",
    )
    second = store.store_bytes(
        _target(),
        body,
        request_url="https://www.sofascore.com/api/v1/event/14025003/lineups",
        http_status=200,
        fetched_at="2026-07-11T00:00:00+00:00",
    )

    loaded, record = store.load_bytes(_target())
    assert loaded == body
    assert first.content_hash == second.content_hash == record.content_hash
    assert first.blob_key == second.blob_key
    assert gzip.decompress(store._read_bytes(record.blob_key)) == body
    assert record.content_type is None  # latest pointer is the second response


def test_path_components_are_encoded_and_cannot_escape(tmp_path):
    store = _store(tmp_path)
    key = store.target_pointer_key(
        _target(source_season_id="../../etc", endpoint="stats/overall")
    )
    assert "../" not in key
    assert "%2F" in key
    assert key.startswith("targets/17/")


def test_blob_hash_and_length_are_validated(tmp_path):
    store = _store(tmp_path)
    record = store.store_bytes(
        _target(),
        b'{"home": []}',
        request_url="https://example.invalid/api",
        http_status=200,
    )
    store._write_bytes(record.blob_key, gzip.compress(b'{"tampered": true}'))
    with pytest.raises(RawPayloadCorrupt, match="Content mismatch"):
        store.load_bytes(_target())


def test_invalid_json_remains_replayable_as_exact_bytes_but_json_load_fails(tmp_path):
    store = _store(tmp_path)
    store.store_bytes(
        _target(),
        b"<html>challenge</html>",
        request_url="https://example.invalid/api",
        http_status=200,
    )
    body, _ = store.load_bytes(_target())
    assert body == b"<html>challenge</html>"
    with pytest.raises(RawPayloadSchemaError):
        store.load_json(_target())


def test_pointer_commit_is_atomic_and_last_good_survives_failure(tmp_path):
    store = _store(tmp_path)
    target = _target()
    store.store_bytes(
        target,
        b'{"version": 1}',
        request_url="https://example.invalid/api",
        http_status=200,
    )
    original_writer = store._write_json_atomic

    def fail_pointer(*args, **kwargs):
        raise OSError("simulated pointer commit failure")

    with patch.object(store, "_write_json_atomic", side_effect=fail_pointer):
        with pytest.raises(OSError):
            store.store_bytes(
                target,
                b'{"version": 2}',
                request_url="https://example.invalid/api",
                http_status=200,
            )
    body, _ = store.load_bytes(target)
    assert json.loads(body) == {"version": 1}
    assert callable(original_writer)


def test_load_record_rejects_blob_key_path_traversal_and_oversized_gzip(
    tmp_path, monkeypatch
):
    from dataclasses import replace

    store = RawPayloadStore.from_uri(str(tmp_path / "raw"))
    target = PayloadTarget("17", "61627", "event", "100", "event", "final")
    record = store.store_bytes(
        target,
        b'{"ok": 1}',
        request_url="https://www.sofascore.com/api/v1/event/100",
        http_status=200,
    )

    traversal = replace(record, blob_key="../../etc/passwd")
    with pytest.raises(RawPayloadCorrupt, match="Invalid raw blob reference"):
        store.load_record(traversal)

    monkeypatch.setattr("scrapers.sofascore.raw_store.MAX_RAW_DECODED_BYTES", 64)
    oversized = gzip.compress(b"x" * 128, mtime=0)
    store._write_bytes(record.blob_key, oversized)
    with pytest.raises(RawPayloadCorrupt, match="exceeds maximum size"):
        store.load_record(record)


def test_load_bytes_avoids_head_and_caches_verified_payloads(tmp_path):
    from scrapers.sofascore.raw_store import RawPayloadNotFound

    inner = fs.LocalFileSystem()
    counts = {"get_file_info": 0, "open_input_file": 0}

    class CountingFS:
        def __getattr__(self, name):
            return getattr(inner, name)

        def get_file_info(self, *args, **kwargs):
            counts["get_file_info"] += 1
            return inner.get_file_info(*args, **kwargs)

        def open_input_file(self, *args, **kwargs):
            counts["open_input_file"] += 1
            return inner.open_input_file(*args, **kwargs)

    store = RawPayloadStore(CountingFS(), str(tmp_path / "raw"))
    target = _target()

    # Cold miss: 0 HEAD calls, 1 open_input_file call.
    with pytest.raises(RawPayloadNotFound):
        store.load_bytes(target)
    assert counts == {"get_file_info": 0, "open_input_file": 1}

    # Write payload and do cold read: 0 HEAD calls, 2 GETs (pointer + blob).
    counts["get_file_info"] = 0
    counts["open_input_file"] = 0
    store.store_bytes(
        target,
        b'{"v": 1}',
        request_url="https://example.invalid/api",
        http_status=200,
    )
    counts["get_file_info"] = 0
    counts["open_input_file"] = 0
    body1, _ = store.load_bytes(target)
    assert body1 == b'{"v": 1}'
    assert counts == {"get_file_info": 0, "open_input_file": 2}

    # Warm re-read: 0 additional S3/FS calls.
    body2, _ = store.load_bytes(target)
    assert body2 == b'{"v": 1}'
    assert counts == {"get_file_info": 0, "open_input_file": 2}

    # Overwriting pointer invalidates cache immediately.
    store.store_bytes(
        target,
        b'{"v": 2}',
        request_url="https://example.invalid/api",
        http_status=200,
    )
    body3, _ = store.load_bytes(target)
    assert body3 == b'{"v": 2}'
