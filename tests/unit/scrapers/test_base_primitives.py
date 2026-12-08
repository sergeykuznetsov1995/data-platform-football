"""Offline unit tests for opt-in scraper base primitives."""

from __future__ import annotations

import gzip
import io
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from scrapers.base.atomic_state import (
    atomic_write_bytes,
    atomic_write_json,
    atomic_write_text,
)
from scrapers.base.dag_env import (
    safe_dag_env,
    validate_env_name,
    validate_env_value,
)
from scrapers.base.resource_guards import (
    managed_connection,
    managed_cursor,
    managed_resource,
)
from scrapers.base.safe_raw import (
    safe_gzip_decompress,
    safe_join_under,
    validate_path_segment,
)


def _gzip_bytes(payload: bytes) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as handle:
        handle.write(payload)
    return buf.getvalue()


class TestAtomicState:
    def test_atomic_write_bytes_creates_parent_and_leaves_no_tmp(self, tmp_path: Path) -> None:
        target = tmp_path / "nested" / "dir" / "state.bin"
        out = atomic_write_bytes(target, b"\x00\x01ok", fsync_dir=True)
        assert out == target
        assert target.read_bytes() == b"\x00\x01ok"
        assert [p.name for p in target.parent.iterdir()] == ["state.bin"]

    def test_atomic_write_json_writes_sorted_with_trailing_newline(self, tmp_path: Path) -> None:
        target = tmp_path / "checkpoint.json"
        atomic_write_json(target, {"b": 2, "a": "текст"})
        raw = target.read_text(encoding="utf-8")
        assert raw.endswith("\n")
        assert json.loads(raw) == {"a": "текст", "b": 2}
        assert raw.index('"a"') < raw.index('"b"')

    @pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
    def test_atomic_write_json_rejects_non_finite_floats(self, tmp_path: Path, bad: float) -> None:
        target = tmp_path / "bad.json"
        with pytest.raises(ValueError):
            atomic_write_json(target, {"x": bad})
        assert not target.exists()

    def test_atomic_write_preserves_target_and_cleans_tmp_on_base_exception(
        self, tmp_path: Path
    ) -> None:
        target = tmp_path / "state.txt"
        atomic_write_text(target, "original")

        with patch("scrapers.base.atomic_state.os.replace", side_effect=KeyboardInterrupt("abort")):
            with pytest.raises(KeyboardInterrupt):
                atomic_write_text(target, "corrupted")

        assert target.read_text(encoding="utf-8") == "original"
        assert [p.name for p in tmp_path.iterdir()] == ["state.txt"]


class TestSafeRaw:
    def test_validate_path_segment_accepts_valid_tokens(self) -> None:
        assert validate_path_segment("sofascore") == "sofascore"
        assert validate_path_segment("match_12345.json.gz") == "match_12345.json.gz"

    @pytest.mark.parametrize(
        "bad",
        [
            "",
            ".",
            "..",
            "../x",
            "a/b",
            "a\\b",
            "a\x00b",
            "a\nb",
            "a\x7fb",
            " padded",
            "padded ",
        ],
    )
    def test_validate_path_segment_rejects_unsafe_values(self, bad: str) -> None:
        with pytest.raises(ValueError):
            validate_path_segment(bad)

    def test_validate_path_segment_rejects_non_str(self) -> None:
        with pytest.raises(ValueError):
            validate_path_segment(123)  # type: ignore[arg-type]

    def test_safe_join_under_allows_nested_paths_and_blocks_symlink_escape(
        self, tmp_path: Path
    ) -> None:
        root = tmp_path / "raw_root"
        outside = tmp_path / "outside"
        root.mkdir()
        outside.mkdir()
        (root / "escape").symlink_to(outside, target_is_directory=True)

        safe = safe_join_under(root, "2026", "match_1.json")
        assert safe == root.resolve() / "2026" / "match_1.json"

        with pytest.raises(ValueError, match="escapes root"):
            safe_join_under(root, "escape", "secret.json")

    def test_safe_gzip_decompress_accepts_exact_limit_and_rejects_bomb(self) -> None:
        payload = b"A" * 1024
        compressed = _gzip_bytes(payload)
        assert safe_gzip_decompress(compressed, max_bytes=1024, chunk_size=128) == payload

        with pytest.raises(ValueError, match="exceeds limit"):
            safe_gzip_decompress(compressed, max_bytes=1023, chunk_size=128)

    @pytest.mark.parametrize("bad_limit", [0, -1, True, False])
    def test_safe_gzip_decompress_rejects_invalid_limits(self, bad_limit: int | bool) -> None:
        compressed = _gzip_bytes(b"ok")
        with pytest.raises(ValueError):
            safe_gzip_decompress(compressed, max_bytes=bad_limit)


class TestResourceGuards:
    def test_managed_resource_closes_on_normal_and_error_exits(self) -> None:
        events: list[str] = []

        class _Closable:
            def close(self) -> None:
                events.append("closed")

        with managed_resource(_Closable()):
            events.append("body1")
        assert events == ["body1", "closed"]

        events.clear()
        with pytest.raises(RuntimeError, match="boom"):
            with managed_resource(_Closable()):
                raise RuntimeError("boom")
        assert events == ["closed"]

    def test_managed_resource_never_masks_primary_exception(self) -> None:
        class _BrokenCloser:
            def close(self) -> None:
                raise OSError("close failed")

        with pytest.raises(ValueError, match="primary"):
            with managed_resource(_BrokenCloser()):
                raise ValueError("primary")

        with pytest.raises(OSError, match="close failed"):
            with managed_resource(_BrokenCloser()):
                pass

    def test_managed_cursor_and_connection(self) -> None:
        closed: list[str] = []

        class _FakeCursor:
            def close(self) -> None:
                closed.append("cursor")

        class _FakeConn:
            def cursor(self) -> _FakeCursor:
                return _FakeCursor()

            def close(self) -> None:
                closed.append("conn")

        with managed_connection(_FakeConn) as conn:
            with managed_cursor(conn) as cur:
                assert isinstance(cur, _FakeCursor)

        assert closed == ["cursor", "conn"]


class TestDagEnv:
    def test_safe_dag_env_allows_jinja_and_serializes_scalars(self) -> None:
        env = safe_dag_env(
            {
                "RUN_DATE": "{{ ds }}",
                "SEASON_ID": 2425,
                "DRY_RUN": False,
                "RATIO": 0.5,
            }
        )
        assert env == {
            "RUN_DATE": "{{ ds }}",
            "SEASON_ID": "2425",
            "DRY_RUN": "false",
            "RATIO": "0.5",
        }

    @pytest.mark.parametrize("bad_name", ["lower", "1ABC", "A-B", "", "A B", "FOO\n", "FOO\x00"])
    def test_validate_env_name_rejects_invalid_names(self, bad_name: str) -> None:
        with pytest.raises(ValueError):
            validate_env_name(bad_name)

    def test_validate_env_value_rejects_none_nan_nul_and_newlines(self) -> None:
        for bad in [None, float("nan"), float("inf"), "a\x00b", "a\nb", "a\rb", object()]:
            with pytest.raises(ValueError):
                validate_env_value(bad, name="KEY")

        assert validate_env_value("line1\nline2", name="MULTI", allow_newlines=True) == "line1\nline2"
