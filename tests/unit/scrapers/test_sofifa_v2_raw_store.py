"""Unit tests for SoFIFA v2 content-addressed (url, roster_id) raw store."""

from __future__ import annotations

import pytest

from scrapers.base.raw_pipeline import FetchedResponse, PlanItem
from scrapers.sofifa_v2 import SoFIFARawStore, canonicalize_sofifa_url


def _item(url: str = "https://sofifa.com/players?hl=en-US&r=270012", roster_id: str = "270012") -> PlanItem:
    return PlanItem(
        item_id=f"players_list:{roster_id}",
        endpoint="players_list",
        url=url,
        scope={"roster_id": roster_id, "gender": "male"},
    )


def _resp(
    url: str = "https://sofifa.com/players?hl=en-US&r=270012",
    body: bytes = b"<html><title>FC27 - Players | SoFIFA</title><body>ok</body></html>",
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> FetchedResponse:
    return FetchedResponse(
        url=url,
        status_code=status_code,
        body=body,
        headers=headers or {},
        fetched_at="2026-12-26T12:00:00+00:00",
        content_type="text/html; charset=utf-8",
    )


class TestSoFIFARawStore:
    def test_canonicalize_sorts_query_params(self):
        u1 = canonicalize_sofifa_url("https://SoFIFA.com/players?r=270012&hl=en-US")
        u2 = canonicalize_sofifa_url("https://sofifa.com/players?hl=en-US&r=270012")
        assert u1 == u2

    def test_save_and_load_by_url_and_roster_with_leading_zero(self, tmp_path):
        store = SoFIFARawStore(tmp_path)
        url = "https://sofifa.com/players?r=070002&hl=en-US"
        item = _item(url=url, roster_id="070002")
        rec = store.save(item, _resp(url=url, body=b"<html><body>FIFA07</body></html>"))

        assert store.has_url_and_roster("https://sofifa.com/players?hl=en-US&r=070002", "070002")
        assert not store.has_url_and_roster(url, "270012")

        by_id = store.load(rec.capture_id, expected_url=url)
        by_key = store.load_by_url_and_roster("https://sofifa.com/players?hl=en-US&r=070002", "070002")
        assert by_id.body == b"<html><body>FIFA07</body></html>"
        assert by_key.capture_id == rec.capture_id
        assert by_key.body_sha256 == rec.body_sha256

    @pytest.mark.parametrize(
        "status_code,body,headers",
        [
            (403, b"<html>blocked</html>", {}),
            (429, b"<html>rate limit</html>", {}),
            (503, b"<html>unavailable</html>", {}),
            (200, b"", {}),
            (200, b"<html><title>Just a moment...</title><script>_cf_chl_opt={};</script></html>", {}),
            (200, b"<html><body>ok</body></html>", {"Cf-Mitigated": "challenge"}),
            (200, b"<html><body>chrome-error://dino/ ERR_NO_SUPPORTED_PROXIES</body></html>", {}),
        ],
    )
    def test_rejects_invalid_payloads_without_poisoning_index(self, tmp_path, status_code, body, headers):
        store = SoFIFARawStore(tmp_path)
        item = _item()
        with pytest.raises(ValueError, match="Refusing to persist invalid SoFIFA payload"):
            store.save(item, _resp(status_code=status_code, body=body, headers=headers))
        assert not store.has_url_and_roster(item.url, "270012")
        assert store.list_replay_entries() == ()

    def test_rejects_path_traversal_roster_id(self, tmp_path):
        store = SoFIFARawStore(tmp_path)
        item = _item(roster_id="../escape")
        with pytest.raises(ValueError):
            store.save(item, _resp())

    def test_list_replay_entries_groups_by_roster_and_item(self, tmp_path):
        store = SoFIFARawStore(tmp_path)
        item1 = _item(url="https://sofifa.com/players?r=270012&offset=0", roster_id="270012")
        r1 = store.save(item1, _resp(url="https://sofifa.com/players?r=270012&offset=0", body=b"<html>p1</html>"), attempt=0)
        r2 = store.save(item1, _resp(url="https://sofifa.com/players?r=270012&offset=75", body=b"<html>p2</html>"), attempt=1)
        item2 = _item(url="https://sofifa.com/players?r=260046&offset=0", roster_id="260046")
        store.save(item2, _resp(url="https://sofifa.com/players?r=260046&offset=0", body=b"<html>p3</html>"))

        entries_27 = store.list_replay_entries(roster_id="270012", endpoint="players_list")
        assert len(entries_27) == 1
        assert entries_27[0].capture_ids == (r1.capture_id, r2.capture_id)
        assert len(store.list_replay_entries()) == 2

    def test_save_uses_fsync_dir_for_blob_manifest_and_index(self, tmp_path, monkeypatch):
        import scrapers.sofifa_v2.raw_store as raw_store_mod

        bytes_calls: list[dict] = []
        json_calls: list[dict] = []
        orig_bytes = raw_store_mod.atomic_write_bytes
        orig_json = raw_store_mod.atomic_write_json

        def _bytes(path, data, **kwargs):
            bytes_calls.append(kwargs)
            return orig_bytes(path, data, **kwargs)

        def _json(path, payload, **kwargs):
            json_calls.append(kwargs)
            return orig_json(path, payload, **kwargs)

        monkeypatch.setattr(raw_store_mod, "atomic_write_bytes", _bytes)
        monkeypatch.setattr(raw_store_mod, "atomic_write_json", _json)

        store = SoFIFARawStore(tmp_path)
        item = _item()
        store.save(item, _resp())

        assert len(bytes_calls) == 1 and bytes_calls[0].get("fsync_dir") is True
        assert len(json_calls) == 2 and all(c.get("fsync_dir") is True for c in json_calls)
