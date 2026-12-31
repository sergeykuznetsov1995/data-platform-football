import gzip
import hashlib
import threading

import pytest

from scrapers.fbref.raw_store import (
    PageTarget,
    RAW_MANIFEST_VERSION_V2,
    RAW_V1_BRIDGE_VERSION,
    RawPageCorrupt,
    RawPageStore,
    RawStoreError,
    match_page_target,
)


def _store(tmp_path) -> RawPageStore:
    return RawPageStore.from_uri(tmp_path.as_uri())


def _contextual_match_target(
    match_id: str, *, competition_id: str, season_id: str
) -> PageTarget:
    base = match_page_target(match_id)
    return PageTarget(
        source=base.source,
        page_kind=base.page_kind,
        target_id=base.target_id,
        canonical_url=base.canonical_url,
        source_ids={
            "competition_id": competition_id,
            "season_id": season_id,
            "match_id": match_id,
        },
    )


def test_v2_commit_preserves_exact_response_bytes_and_metrics(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    body = b"\x00<html>\r\nFBref \xe2\x98\x83</html>\xff"

    record = store.commit_fetch(
        target,
        body,
        logical_refresh_id="refresh-1",
        attempt_id="attempt-1",
        http_status=200,
        fetched_at="2026-07-11T10:00:00+00:00",
        headers={
            "ETag": '"abc"',
            "Last-Modified": "yesterday",
            "Content-Type": "text/html",
            "Set-Cookie": "session=secret",
            "Authorization": "Bearer secret",
            "X-Api-Key": "secret",
        },
        wire_bytes=123,
        provider_billed_bytes=456,
        latency_ms=78,
        http_requests=2,
        http_status_history=(500, 200),
        browser_bootstrap_attempts=2,
        browser_unobserved_bytes=789,
        transport_version="curl-cffi-v1",
        session_version="clearance-v2",
    )

    response, loaded = store.load_response("refresh-1")
    effective, effective_record = store.load_fetch("refresh-1")
    assert response == effective == body
    assert loaded == effective_record == record
    assert record.manifest_version == RAW_MANIFEST_VERSION_V2
    assert record.response_hash == record.content_hash == hashlib.sha256(body).hexdigest()
    assert record.response_bytes == record.decoded_bytes == len(body)
    assert record.wire_bytes == 123
    assert record.provider_billed_bytes == 456
    assert record.http_requests == 2
    assert record.http_status_history == (500, 200)
    assert record.browser_bootstrap_attempts == 2
    assert record.browser_unobserved_bytes == 789
    assert record.etag == '"abc"'
    assert record.last_modified == "yesterday"
    assert record.headers == {
        "content-type": "text/html",
        "etag": '"abc"',
        "last-modified": "yesterday",
    }
    assert gzip.decompress(store._read_bytes(record.blob_key)) == body
    assert store.has_fetch("refresh-1")


def test_v2_old_manifest_infers_one_final_http_status(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    record = store.commit_fetch(
        target,
        b"<html>old manifest</html>",
        logical_refresh_id="refresh-old",
        http_status=200,
    )
    key = store.fetch_manifest_key(record.logical_refresh_id)
    payload = store.read_manifest(key)
    payload.pop("http_requests")
    payload.pop("http_status_history")
    store._write_json(key, payload)

    _, loaded = store.load_fetch(record.logical_refresh_id)

    assert loaded.http_requests == 1
    assert loaded.http_status_history == (200,)
    assert loaded.browser_bootstrap_attempts == 0
    assert loaded.browser_unobserved_bytes == 0


def test_v2_logical_refresh_is_append_only_and_retry_safe(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    body = b"<html>one</html>"
    first = store.commit_fetch(
        target,
        body,
        logical_refresh_id="refresh-1",
        http_status=200,
        fetched_at="2026-07-11T10:00:00+00:00",
    )
    retry = store.commit_fetch(
        target,
        body,
        logical_refresh_id="refresh-1",
        http_status=200,
        fetched_at="2026-07-11T11:00:00+00:00",
    )

    assert retry == first
    assert retry.fetched_at == "2026-07-11T10:00:00+00:00"
    with pytest.raises(RawStoreError, match="immutable"):
        store.commit_fetch(
            target,
            b"<html>different</html>",
            logical_refresh_id="refresh-1",
            http_status=200,
        )


def test_exact_recovery_repairs_crash_between_fetch_manifest_and_history(
    tmp_path,
    monkeypatch,
):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    manifest_key = store.fetch_manifest_key("refresh-crash")
    history_key = store._v2_target_history_manifest_key(
        target, "refresh-crash"
    )
    mirror_key = store._v2_target_manifest_key(target)
    publish = store._publish_target_record

    def crash_before_history(*_args, **_kwargs):
        raise RuntimeError("simulated crash before target history")

    monkeypatch.setattr(store, "_publish_target_record", crash_before_history)
    with pytest.raises(RuntimeError, match="before target history"):
        store.commit_fetch(
            target,
            b"<html>durable exact response</html>",
            logical_refresh_id="refresh-crash",
            http_status=200,
        )

    assert store._exists(manifest_key)
    assert not store._exists(history_key)
    assert not store._exists(mirror_key)
    manifest_before = store._read_bytes(manifest_key)

    monkeypatch.setattr(store, "_publish_target_record", publish)
    recovered = store.import_fetch_from_available_raw(
        target,
        logical_refresh_id="refresh-crash",
        attempt_id="retry-attempt",
    )

    assert recovered is not None
    assert store._read_bytes(manifest_key) == manifest_before
    assert store._fetch_record(store._read_json(history_key), history_key) == recovered
    assert store._fetch_record(store._read_json(mirror_key), mirror_key) == recovered


def test_exact_recovery_repairs_crash_between_history_and_mirror(
    tmp_path,
    monkeypatch,
):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    manifest_key = store.fetch_manifest_key("refresh-crash")
    history_key = store._v2_target_history_manifest_key(
        target, "refresh-crash"
    )
    mirror_key = store._v2_target_manifest_key(target)
    write_json = store._write_json

    def crash_before_mirror(relative, payload):
        if relative == mirror_key:
            raise RuntimeError("simulated crash before target mirror")
        write_json(relative, payload)

    monkeypatch.setattr(store, "_write_json", crash_before_mirror)
    with pytest.raises(RuntimeError, match="before target mirror"):
        store.commit_fetch(
            target,
            b"<html>durable exact response</html>",
            logical_refresh_id="refresh-crash",
            http_status=200,
        )

    assert store._exists(manifest_key)
    assert store._exists(history_key)
    assert not store._exists(mirror_key)
    manifest_before = store._read_bytes(manifest_key)
    history_before = store._read_bytes(history_key)

    monkeypatch.setattr(store, "_write_json", write_json)
    recovered = store.import_fetch_from_available_raw(
        target,
        logical_refresh_id="refresh-crash",
        attempt_id="retry-attempt",
    )

    assert recovered is not None
    assert store._read_bytes(manifest_key) == manifest_before
    assert store._read_bytes(history_key) == history_before
    assert store._fetch_record(store._read_json(mirror_key), mirror_key) == recovered


def test_v2_304_keeps_prior_effective_html_and_exact_empty_response(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    html = b"<html>cached</html>"
    first = store.commit_fetch(
        target,
        html,
        logical_refresh_id="refresh-1",
        http_status=200,
        headers={"etag": '"v1"'},
    )
    not_modified = store.commit_fetch(
        target,
        b"",
        logical_refresh_id="refresh-2",
        http_status=304,
        headers={"etag": '"v1"'},
        wire_bytes=99,
    )

    exact_response, _ = store.load_response("refresh-2")
    effective, loaded = store.load_fetch("refresh-2")
    assert not_modified == loaded
    assert exact_response == b""
    assert effective == html
    assert loaded.not_modified is True
    assert loaded.content_changed is False
    assert loaded.content_hash == first.content_hash
    assert loaded.response_hash == hashlib.sha256(b"").hexdigest()
    assert loaded.blob_key == first.blob_key
    assert loaded.response_blob_key != first.blob_key


def test_v2_304_without_prior_content_fails_closed(tmp_path):
    store = _store(tmp_path)
    with pytest.raises(RawStoreError, match="previously committed"):
        store.commit_fetch(
            match_page_target("a071faa8"),
            b"",
            logical_refresh_id="refresh-1",
            http_status=304,
        )
    assert not store.has_fetch("refresh-1")


def test_v2_304_uses_explicit_control_committed_content_hash(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    control_committed = store.commit_fetch(
        target,
        b"<html>control A</html>",
        logical_refresh_id="refresh-A",
        http_status=200,
    )
    store.commit_fetch(
        target,
        b"<html>raw-only B</html>",
        logical_refresh_id="refresh-B",
        http_status=200,
    )

    not_modified = store.commit_fetch(
        target,
        b"",
        logical_refresh_id="refresh-304",
        http_status=304,
        base_content_hash=control_committed.content_hash,
    )

    effective, _ = store.load_fetch(not_modified.logical_refresh_id)
    assert effective == b"<html>control A</html>"
    assert not_modified.content_hash == control_committed.content_hash
    assert not_modified.previous_content_hash == control_committed.content_hash


def test_retrying_older_refresh_does_not_regress_latest_pointer(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    first_body = b"<html>first</html>"
    second_body = b"<html>second</html>"
    store.commit_fetch(
        target,
        first_body,
        logical_refresh_id="refresh-1",
        http_status=200,
    )
    newest = store.commit_fetch(
        target,
        second_body,
        logical_refresh_id="refresh-2",
        http_status=200,
    )
    store.commit_fetch(
        target,
        first_body,
        logical_refresh_id="refresh-1",
        http_status=200,
    )

    latest_body, latest = store.load_latest_response(target)
    assert latest_body == second_body
    assert latest.logical_refresh_id == newest.logical_refresh_id


def test_match_history_accepts_same_match_rediscovered_in_another_season(
    tmp_path,
):
    store = _store(tmp_path)
    old_target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2025-2026"
    )
    current_target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    old = store.commit_fetch(
        old_target,
        b"<html>old observation</html>",
        logical_refresh_id="refresh-old",
        http_status=200,
    )

    current = store.commit_fetch(
        current_target,
        b"<html>current observation</html>",
        logical_refresh_id="refresh-current",
        http_status=200,
    )

    body, latest = store.load_latest_response(current_target)
    assert body == b"<html>current observation</html>"
    assert latest == current
    assert current.previous_content_hash == old.content_hash
    assert current.source_ids == current_target.source_ids


def test_match_history_still_rejects_another_match_id(tmp_path):
    store = _store(tmp_path)
    target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    record = store.commit_fetch(
        target,
        b"<html>match</html>",
        logical_refresh_id="refresh-match",
        http_status=200,
    )
    history_key = store._v2_target_history_manifest_key(
        target, record.logical_refresh_id
    )
    payload = store.read_manifest(history_key)
    payload["source_ids"] = {
        **payload["source_ids"],
        "match_id": "deadbeef",
    }
    store._write_json(history_key, payload)

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.load_latest_response(target)


def test_match_commit_rejects_matching_malformed_match_ids(tmp_path):
    store = _store(tmp_path)
    body = b"<html>malformed match identity</html>"
    target = PageTarget(
        source="fbref",
        page_kind="match",
        target_id="fbref:match:not-a-match",
        canonical_url="https://fbref.com/en/matches/not-a-match",
        source_ids={
            "competition_id": "69",
            "season_id": "2026-2027",
            "match_id": "not-a-match",
        },
    )
    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.commit_fetch(
            target,
            body,
            logical_refresh_id="refresh-malformed",
            http_status=200,
        )
    assert not store.has_fetch("refresh-malformed")
    assert not store._exists(
        store._v2_target_history_manifest_key(target, "refresh-malformed")
    )
    assert not store._exists(store._v2_target_manifest_key(target))
    assert not store._exists(
        store._blob_key(hashlib.sha256(body).hexdigest())
    )


def test_match_commit_rejects_internally_mismatched_identity_without_writes(
    tmp_path,
):
    store = _store(tmp_path)
    target = PageTarget(
        source="fbref",
        page_kind="match",
        target_id="fbref:match:deadbeef",
        canonical_url="https://fbref.com/en/matches/08171559",
        source_ids={"match_id": "08171559"},
    )

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.commit_fetch(
            target,
            b"<html>mismatched match identity</html>",
            logical_refresh_id="refresh-mismatched",
            http_status=200,
        )
    assert not store.has_fetch("refresh-mismatched")
    assert not store._exists(
        store._v2_target_history_manifest_key(target, "refresh-mismatched")
    )
    assert not store._exists(store._v2_target_manifest_key(target))


def test_v2_pointer_imports_same_match_with_current_season_context(tmp_path):
    store = _store(tmp_path)
    old_target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2025-2026"
    )
    current_target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    old = store.commit_fetch(
        old_target,
        b"<html>old observation</html>",
        logical_refresh_id="refresh-old",
        http_status=200,
    )
    old_history_key = store._v2_target_history_manifest_key(
        old_target, old.logical_refresh_id
    )
    store.filesystem.delete_file(store._path(old_history_key))
    old_mirror_key = store._v2_target_manifest_key(old_target)
    old_mirror = store._read_bytes(old_mirror_key)

    imported = store.import_fetch_from_available_raw(
        current_target,
        logical_refresh_id="refresh-imported",
    )

    assert imported is not None
    body, loaded = store.load_fetch(imported.logical_refresh_id)
    assert body == b"<html>old observation</html>"
    assert loaded == imported
    assert imported.source_ids == current_target.source_ids
    assert imported.http_requests == 0
    assert imported.imported_from_manifest_key == store._fetch_manifest_key(
        old.logical_refresh_id
    )
    assert store._read_bytes(old_mirror_key) == old_mirror


def test_v2_pointer_import_rejects_record_url_for_another_match(tmp_path):
    store = _store(tmp_path)
    target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    record = store.commit_fetch(
        target,
        b"<html>match</html>",
        logical_refresh_id="refresh-match",
        http_status=200,
    )
    history_key = store._v2_target_history_manifest_key(
        target, record.logical_refresh_id
    )
    store.filesystem.delete_file(store._path(history_key))
    mirror_key = store._v2_target_manifest_key(target)
    payload = store.read_manifest(mirror_key)
    payload["canonical_url"] = "https://fbref.com/en/matches/deadbeef"
    store._write_json(mirror_key, payload)

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.import_fetch_from_available_raw(
            target,
            logical_refresh_id="refresh-imported",
        )
    assert not store.has_fetch("refresh-imported")


def test_v2_pointer_304_still_rejects_another_match_id(tmp_path):
    store = _store(tmp_path)
    target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    record = store.commit_fetch(
        target,
        b"<html>match</html>",
        logical_refresh_id="refresh-match",
        http_status=200,
    )
    history_key = store._v2_target_history_manifest_key(
        target, record.logical_refresh_id
    )
    store.filesystem.delete_file(store._path(history_key))
    mirror_key = store._v2_target_manifest_key(target)
    payload = store.read_manifest(mirror_key)
    payload["source_ids"] = {
        **payload["source_ids"],
        "match_id": "deadbeef",
    }
    store._write_json(mirror_key, payload)

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.commit_fetch(
            target,
            b"",
            logical_refresh_id="refresh-304",
            http_status=304,
        )
    assert not store.has_fetch("refresh-304")


def test_v2_pointer_304_rejects_record_url_for_another_match(tmp_path):
    store = _store(tmp_path)
    target = _contextual_match_target(
        "08171559", competition_id="69", season_id="2026-2027"
    )
    record = store.commit_fetch(
        target,
        b"<html>match</html>",
        logical_refresh_id="refresh-match",
        http_status=200,
    )
    history_key = store._v2_target_history_manifest_key(
        target, record.logical_refresh_id
    )
    store.filesystem.delete_file(store._path(history_key))
    mirror_key = store._v2_target_manifest_key(target)
    payload = store.read_manifest(mirror_key)
    payload["canonical_url"] = "https://fbref.com/en/matches/deadbeef"
    store._write_json(mirror_key, payload)

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.commit_fetch(
            target,
            b"",
            logical_refresh_id="refresh-304",
            http_status=304,
        )
    assert not store.has_fetch("refresh-304")


def test_delayed_first_commit_cannot_regress_latest_or_304_base(
    tmp_path,
    monkeypatch,
):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    first_body = b"<html>A</html>"
    second_body = b"<html>B</html>"
    first_blocked = threading.Event()
    release_first = threading.Event()
    errors = []
    original_store_blob = store._store_verified_blob

    def delayed_store_blob(raw):
        if raw == first_body:
            first_blocked.set()
            assert release_first.wait(timeout=5)
        return original_store_blob(raw)

    monkeypatch.setattr(store, "_store_verified_blob", delayed_store_blob)

    def commit_first():
        try:
            store.commit_fetch(
                target,
                first_body,
                logical_refresh_id="refresh-A",
                http_status=200,
            )
        except Exception as exc:  # noqa: BLE001 - asserted in parent thread
            errors.append(exc)

    thread = threading.Thread(target=commit_first)
    thread.start()
    assert first_blocked.wait(timeout=5)
    second = store.commit_fetch(
        target,
        second_body,
        logical_refresh_id="refresh-B",
        http_status=200,
    )
    release_first.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert errors == []
    latest_body, latest = store.load_latest_response(target)
    assert latest_body == second_body
    assert latest.logical_refresh_id == second.logical_refresh_id
    mirror = store.read_manifest(store._v2_target_manifest_key(target))
    assert mirror["logical_refresh_id"] == second.logical_refresh_id

    not_modified = store.commit_fetch(
        target,
        b"",
        logical_refresh_id="refresh-304",
        http_status=304,
    )
    effective, _ = store.load_fetch(not_modified.logical_refresh_id)
    assert effective == second_body
    assert not_modified.previous_content_hash == second.content_hash


def test_v2_read_detects_corrupt_blob_and_unknown_billing_stays_null(tmp_path):
    store = _store(tmp_path)
    record = store.commit_fetch(
        match_page_target("a071faa8"),
        b"<html>test</html>",
        logical_refresh_id="refresh-1",
        http_status=200,
    )
    assert record.provider_billed_bytes is None
    store._write_bytes(record.response_blob_key, b"not-gzip")
    with pytest.raises(RawPageCorrupt, match="Encoded size mismatch|Invalid gzip"):
        store.load_response("refresh-1")


def test_v1_target_manifest_imports_to_bounded_v2_logical_fetch(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    html = "<html>legacy raw</html>"
    legacy = store.store_html(
        target,
        html,
        fetched_at="2026-07-01T10:00:00+00:00",
    )

    imported = store.import_fetch_from_available_raw(
        target,
        logical_refresh_id="refresh-import",
        attempt_id="attempt-import",
    )

    assert imported is not None
    body, loaded = store.load_fetch("refresh-import")
    assert body == html.encode("utf-8")
    assert loaded == imported
    assert imported.content_hash == legacy.content_hash
    assert imported.fetched_at == legacy.fetched_at
    assert imported.fetcher_version == RAW_V1_BRIDGE_VERSION
    assert imported.wire_bytes == imported.provider_billed_bytes == 0
    assert imported.http_requests == 0
    assert imported.http_status_history == ()
    assert imported.imported_from_manifest_key == store._target_manifest_key(
        target
    )


def test_v1_import_fails_closed_on_source_identity_mismatch(tmp_path):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    store.store_html(target, "<html>legacy raw</html>")
    key = store._target_manifest_key(target)
    payload = store.read_manifest(key)
    payload["source_ids"] = {"match_id": "deadbeef"}
    store._write_json(key, payload)

    with pytest.raises(RawPageCorrupt, match="identity mismatch"):
        store.import_fetch_from_available_raw(
            target,
            logical_refresh_id="refresh-import",
        )
    assert not store.has_fetch("refresh-import")


def test_v2_http_200_uses_target_mirror_without_reading_prior_blob_or_history(
    tmp_path, monkeypatch
):
    store = _store(tmp_path)
    target = match_page_target("a071faa8")
    store.commit_fetch(
        target,
        b"<html>first</html>",
        logical_refresh_id="refresh-1",
        http_status=200,
    )
    store.commit_fetch(
        target,
        b"<html>second</html>",
        logical_refresh_id="refresh-2",
        http_status=200,
    )

    def _forbid_history(_target):
        raise AssertionError("O(N) history scan must not run on normal HTTP 200")

    def _forbid_load_latest(_target):
        raise AssertionError("prior HTML blob must not be downloaded on HTTP 200")

    monkeypatch.setattr(store, "_latest_history_record", _forbid_history)
    monkeypatch.setattr(store, "load_latest_response", _forbid_load_latest)

    third = store.commit_fetch(
        target,
        b"<html>third</html>",
        logical_refresh_id="refresh-3",
        http_status=200,
    )
    assert third.content_changed is True
    body, latest = store.load_fetch(third.logical_refresh_id)
    assert body == b"<html>third</html>"
    assert latest.previous_content_hash is not None
