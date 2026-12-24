import gzip
import json

import pytest

from scrapers.fotmob.raw_store import (
    RAW_MANIFEST_VERSION,
    FotMobRawStore,
    RawStoreError,
    RawTargetCorrupt,
    RawTargetNotFound,
)
from scrapers.fotmob.transport import canonicalize_target


def _store(tmp_path):
    return FotMobRawStore.from_uri(tmp_path.as_uri())


def test_round_trip_is_content_addressed_and_deterministic(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"season": "2025/2026", "id": 47})
    body = b'{"name":"Premier League","id":47}'

    first = store.store(
        target,
        body,
        fetched_at="2026-07-11T10:00:00+00:00",
        etag='"league-v1"',
        last_modified="Fri, 10 Jul 2026 12:00:00 GMT",
        source_encoded_bytes=21,
    )
    second = store.store(
        target,
        body,
        fetched_at="2026-07-11T10:00:00+00:00",
        etag='"league-v1"',
        source_encoded_bytes=21,
    )

    loaded, record = store.load(target)
    assert loaded == body
    assert record.manifest_version == RAW_MANIFEST_VERSION
    assert first.content_hash == second.content_hash == record.content_hash
    assert first.blob_key == second.blob_key
    assert record.raw_uri.endswith(f"/{record.blob_key}")
    assert record.etag == '"league-v1"'
    assert record.decoded_bytes == len(body)
    assert record.validated_at == record.fetched_at
    assert gzip.decompress(store._read_bytes(record.blob_key)) == body
    assert store.load_target_key(target.target_key) == (body, record)


def test_equivalent_query_order_uses_one_target_manifest(tmp_path):
    store = _store(tmp_path)
    first = canonicalize_target(
        "https://www.fotmob.com/api/data/leagues?season=2025%2F2026&id=47"
    )
    second = canonicalize_target("leagues", {"id": 47, "season": "2025/2026"})
    assert first == second

    store.store(first, b'{"ok":true}')
    assert store.has_target(second)
    assert store.load(second)[0] == b'{"ok":true}'


def test_validated_selected_season_blob_can_be_durably_aliased(tmp_path):
    store = _store(tmp_path)
    selected = canonicalize_target("leagues", {"id": 47})
    exact = canonicalize_target("leagues", {"id": 47, "season": "2025/2026"})
    body = b'{"details":{"selectedSeason":"2025/2026"}}'
    source_record = store.store(selected, body, etag='"selected-v1"')

    alias_record = store.alias(selected, exact)

    assert store.load(exact)[0] == body
    assert alias_record.target_key == exact.target_key
    assert alias_record.canonical_url == exact.canonical_url
    assert alias_record.blob_key == source_record.blob_key
    assert alias_record.raw_uri == source_record.raw_uri
    assert store._exists(store._manifest_key(selected.target_key))
    assert store._exists(store._manifest_key(exact.target_key))


def test_missing_corrupt_and_mismatched_targets_fail_closed(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("allLeagues")
    with pytest.raises(RawTargetNotFound):
        store.load(target)

    record = store.store(target, b'{"leagues":[]}')
    store._write_bytes(record.blob_key, b"not-gzip")
    with pytest.raises(RawTargetCorrupt):
        store.load(target)

    # A subsequent successful fetch of the same content repairs a damaged
    # content-addressed object instead of republishing a broken manifest.
    store.store(target, b'{"leagues":[]}')
    assert store.load(target)[0] == b'{"leagues":[]}'

    # Alter the committed canonical URL.  A SHA key is
    # not accepted as sufficient evidence when its manifest identity differs.
    manifest_key = store._manifest_key(target.target_key)
    manifest = json.loads(store._read_bytes(manifest_key))
    manifest["canonical_url"] = "https://www.fotmob.com/api/data/leagues?id=47"
    store._write_bytes(manifest_key, json.dumps(manifest).encode())
    with pytest.raises(RawTargetCorrupt):
        store.load(target)
    with pytest.raises(RawTargetCorrupt):
        store.load_target_key(target.target_key)


def test_target_key_load_rejects_manifest_blob_path_substitution(tmp_path):
    store = FotMobRawStore.from_uri(tmp_path.as_uri())
    target = canonicalize_target("leagues", {"id": 47})
    store.store(target, b'{"ok":true}')
    manifest_key = store._manifest_key(target.target_key)
    manifest = json.loads(store._read_bytes(manifest_key))
    manifest["blob_key"] = "../../outside.json.gz"
    store._write_bytes(manifest_key, json.dumps(manifest).encode())

    with pytest.raises(RawTargetCorrupt, match="Target mismatch"):
        store.load_target_key(target.target_key)

    manifest["blob_key"] = store._blob_key(manifest["content_hash"])
    manifest["raw_uri"] = "file:///unrelated/object.json.gz"
    store._write_bytes(manifest_key, json.dumps(manifest).encode())
    with pytest.raises(RawTargetCorrupt, match="Target mismatch"):
        store.load_target_key(target.target_key)

    manifest["raw_uri"] = store._uri(manifest["blob_key"])
    manifest["canonical_url"] = None
    store._write_bytes(manifest_key, json.dumps(manifest).encode())
    with pytest.raises(RawTargetCorrupt, match="Target mismatch"):
        store.load_target_key(target.target_key)


def test_store_rejects_invalid_target_keys_and_non_bytes(tmp_path):
    store = _store(tmp_path)
    target = canonicalize_target("allLeagues")
    with pytest.raises(TypeError):
        store.store(target, "{}")

    class BadTarget:
        canonical_url = "https://www.fotmob.com/api/data/allLeagues"
        target_key = "../escape"

    with pytest.raises(ValueError):
        store.store(BadTarget(), b"{}")


def test_from_env_optional_and_required(monkeypatch):
    monkeypatch.delenv("FOTMOB_RAW_STORE_URI", raising=False)
    assert FotMobRawStore.from_env() is None
    with pytest.raises(RawStoreError):
        FotMobRawStore.from_env(optional=False)


def test_store_repairs_corrupted_gzip_raising_zlib_error(tmp_path, monkeypatch):
    import gzip
    import zlib

    store = _store(tmp_path)
    target = canonicalize_target("allLeagues")
    body = b'{"ok": true}'
    record = store.store(target, body)

    fresh = _store(tmp_path)
    real_decompress = gzip.decompress
    monkeypatch.setattr(
        gzip,
        "decompress",
        lambda _data: (_ for _ in ()).throw(zlib.error("corrupt deflate stream")),
    )
    repaired = fresh.store(target, body)
    monkeypatch.setattr(gzip, "decompress", real_decompress)

    assert repaired.content_hash == record.content_hash
    assert fresh.load(target)[0] == body


def test_raw_store_rejects_path_traversal_and_oversized_gzip_blobs(
    tmp_path, monkeypatch
):
    import scrapers.fotmob.raw_store as raw_store_mod

    store = _store(tmp_path)
    for bad_rel in ("", "/etc/passwd", "../outside", "a/../b", "a\\b", "a\x00b"):
        with pytest.raises(ValueError):
            store._path(bad_rel)
    for bad_hash in ("short", "G" * 64, "../" + "a" * 61):
        with pytest.raises(ValueError):
            store._blob_key(bad_hash)

    target = canonicalize_target("allLeagues")
    body = b'{"leagues": ["' + (b"a" * 128) + b'"]}'
    store.store(target, body)
    monkeypatch.setattr(raw_store_mod, "MAX_DECOMPRESSED_BLOB_BYTES", 32)
    with pytest.raises(ValueError, match="exceeds limit"):
        store.store(target, body)
    with pytest.raises(RawTargetCorrupt, match="Invalid gzip blob"):
        store.load_target_key(target.target_key)


def test_touch_validated_updates_manifest_without_recompressing(
    tmp_path, monkeypatch
):
    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 47})
    body = b'{"name":"Premier League","id":47}'
    initial = store.store(
        target,
        body,
        fetched_at="2026-12-20T10:00:00+00:00",
        validated_at="2026-12-20T10:00:00+00:00",
        etag='"v1"',
        last_modified="Sun, 20 Dec 2026 10:00:00 GMT",
        source_encoded_bytes=18,
    )

    monkeypatch.setattr(
        gzip,
        "compress",
        lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("unexpected gzip.compress")),
    )
    updated = store.touch_validated(
        target,
        initial,
        validated_at="2026-12-21T10:00:00+00:00",
        etag='"v2"',
    )

    assert updated.validated_at == "2026-12-21T10:00:00+00:00"
    assert updated.etag == '"v2"'
    assert updated.last_modified == "Sun, 20 Dec 2026 10:00:00 GMT"
    assert updated.fetched_at == "2026-12-20T10:00:00+00:00"
    assert updated.content_hash == initial.content_hash
    assert updated.stored_bytes == initial.stored_bytes

    loaded_body, loaded_record = store.load(target)
    assert loaded_body == body
    assert loaded_record == updated


def test_touch_validated_rejects_unverified_blob_or_target_mismatch(tmp_path):
    from dataclasses import replace

    store = _store(tmp_path)
    target = canonicalize_target("leagues", {"id": 47})
    other = canonicalize_target("leagues", {"id": 42})
    record = store.store(target, b'{"id":47}')

    fresh_store = _store(tmp_path)
    with pytest.raises(RawTargetCorrupt, match="verified"):
        fresh_store.touch_validated(target, record)

    with pytest.raises(RawTargetCorrupt, match="Target mismatch"):
        store.touch_validated(other, record)

    with pytest.raises(RawTargetCorrupt, match="Target mismatch"):
        store.touch_validated(target, replace(record, raw_uri="s3://wrong/blob"))
