"""Raw store keys keep their layout and cannot leave the store root."""

from __future__ import annotations

import hashlib

import pytest

from scrapers.espn.raw_store import EspnRawStore
from scrapers.sofascore.raw_store import RawPayloadStore

DIGEST = hashlib.sha256(b"payload").hexdigest()
BAD_KEYS = (
    "blobs/../../etc/passwd",
    "../outside.json",
    "blobs//x.json",
    "/abs.json",
    "blobs/./x.json",
    "blobs/a\x00b",
)


@pytest.mark.unit
def test_espn_keys_resolve_to_the_same_layout(tmp_path):
    store = EspnRawStore.from_uri(tmp_path.as_uri())
    assert store._path(store._blob_key(DIGEST)) == (
        f"{tmp_path}/blobs/sha256/{DIGEST[:2]}/{DIGEST}.json.gz"
    )
    assert store._path(store._alias_key(DIGEST)) == (
        f"{tmp_path}/targets/sha256/{DIGEST[:2]}/{DIGEST}.json"
    )


@pytest.mark.unit
def test_sofascore_keys_resolve_to_the_same_layout(tmp_path):
    store = RawPayloadStore.from_uri(tmp_path.as_uri())
    assert store._path(store.blob_key(DIGEST)) == (
        f"{tmp_path}/blobs/sha256/{DIGEST[:2]}/{DIGEST}.json.gz"
    )


@pytest.mark.unit
@pytest.mark.parametrize("key", BAD_KEYS)
@pytest.mark.parametrize("factory", (EspnRawStore.from_uri, RawPayloadStore.from_uri))
def test_traversal_or_empty_segments_are_rejected(tmp_path, factory, key):
    store = factory(tmp_path.as_uri())
    with pytest.raises(ValueError):
        store._path(key)
