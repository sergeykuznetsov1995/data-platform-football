"""Atomic file write primitives for scraper checkpoints and state files."""

from __future__ import annotations

import errno
import json
import os
import tempfile
from contextlib import suppress
from pathlib import Path
from typing import Any

_SUPPORTED_DIR_FSYNC_ERRNOS = frozenset(
    {
        errno.EINVAL,
        errno.EBADF,
        errno.EACCES,
        errno.ENOTSUP,
        getattr(errno, "EOPNOTSUPP", errno.ENOTSUP),
    }
)


def _fsync_directory(directory: Path) -> None:
    """Flush directory entry metadata when the underlying filesystem supports it."""
    dir_fd = os.open(str(directory), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        if exc.errno not in _SUPPORTED_DIR_FSYNC_ERRNOS:
            raise
    finally:
        os.close(dir_fd)


def atomic_write_bytes(
    path: str | Path,
    data: bytes,
    *,
    fsync_dir: bool = False,
) -> Path:
    """Atomically write *data* to *path* using a same-directory temporary file."""
    target = Path(path)
    parent = target.parent
    parent.mkdir(parents=True, exist_ok=True)

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=str(parent),
    )
    fd_open = True
    try:
        with os.fdopen(fd, "wb") as handle:
            fd_open = False
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        if fd_open:
            with suppress(OSError):
                os.close(fd)
        with suppress(FileNotFoundError):
            os.unlink(tmp_name)
        raise

    if fsync_dir:
        _fsync_directory(parent)
    return target


def atomic_write_text(
    path: str | Path,
    text: str,
    *,
    encoding: str = "utf-8",
    fsync_dir: bool = False,
) -> Path:
    """Atomically write *text* encoded as *encoding* to *path*."""
    return atomic_write_bytes(path, text.encode(encoding), fsync_dir=fsync_dir)


def atomic_write_json(
    path: str | Path,
    payload: Any,
    *,
    indent: int = 2,
    sort_keys: bool = True,
    ensure_ascii: bool = False,
    fsync_dir: bool = False,
) -> Path:
    """Atomically write JSON *payload* to *path*, rejecting NaN/Infinity values."""
    serialized = (
        json.dumps(
            payload,
            indent=indent,
            sort_keys=sort_keys,
            ensure_ascii=ensure_ascii,
            allow_nan=False,
        )
        + "\n"
    )
    return atomic_write_text(path, serialized, fsync_dir=fsync_dir)
