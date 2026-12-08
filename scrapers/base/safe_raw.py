"""Safe path construction and bounded gzip decompression for raw payload stores."""

from __future__ import annotations

import gzip
import io
from pathlib import Path
from typing import Union

DEFAULT_MAX_GZIP_BYTES = 64 * 1024 * 1024
BytesLike = Union[bytes, bytearray, memoryview]


def validate_path_segment(segment: str, *, name: str = "segment") -> str:
    """Validate a single relative path segment against traversal and control chars."""
    if not isinstance(segment, str):
        raise ValueError(f"{name} must be a string, got {type(segment).__name__}")
    if not segment:
        raise ValueError(f"{name} must not be empty")
    if segment != segment.strip():
        raise ValueError(f"{name} must not have leading or trailing whitespace")
    if segment in {".", ".."}:
        raise ValueError(f"{name} must not be '.' or '..'")
    if "/" in segment or "\\" in segment:
        raise ValueError(f"{name} must not contain path separators")
    if "\x00" in segment:
        raise ValueError(f"{name} must not contain NUL bytes")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in segment):
        raise ValueError(f"{name} must not contain ASCII control characters")
    return segment


def safe_join_under(root: str | Path, *segments: str) -> Path:
    """Resolve *segments* under *root*, blocking path traversal and symlink escapes."""
    root_resolved = Path(root).resolve()
    validated = [validate_path_segment(seg, name=f"segment[{idx}]") for idx, seg in enumerate(segments)]
    candidate = root_resolved.joinpath(*validated).resolve()
    if not candidate.is_relative_to(root_resolved):
        raise ValueError(f"Path {candidate} escapes root {root_resolved}")
    if validated and candidate == root_resolved:
        raise ValueError(f"Path {candidate} must remain strictly below root {root_resolved}")
    return candidate


def safe_gzip_decompress(
    data: BytesLike,
    *,
    max_bytes: int = DEFAULT_MAX_GZIP_BYTES,
    chunk_size: int = 65536,
) -> bytes:
    """Stream-decompress gzip *data* while enforcing an upper bound of *max_bytes*."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
        raise ValueError(f"max_bytes must be a positive integer, got {max_bytes!r}")
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
        raise ValueError(f"chunk_size must be a positive integer, got {chunk_size!r}")

    chunks: list[bytes] = []
    total = 0
    with gzip.GzipFile(fileobj=io.BytesIO(data), mode="rb") as stream:
        while True:
            remaining = max_bytes - total
            to_read = min(chunk_size, remaining + 1)
            chunk = stream.read(to_read)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(
                    f"Decompressed gzip payload exceeds limit of {max_bytes} bytes"
                )
            chunks.append(chunk)
    return b"".join(chunks)
