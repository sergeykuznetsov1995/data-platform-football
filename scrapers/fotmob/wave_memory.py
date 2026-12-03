"""Temporary in-process wave storage for the late pass of the FotMob runner.

During a bounded refresh wave the runner may queue many season bundles for
the late pass while only their compact late projection is actually needed.
:class:`WaveStore` spills those compact bundles to exactly one private,
anonymous temporary file created lazily on first write, keeping only an
offset per queued element in memory.  The file is produced and read within
the same process, never named on disk and never exposed as external bytes.
"""

from __future__ import annotations

import os
import pickle
import tempfile
from collections.abc import Iterator, Mapping, MutableMapping
from dataclasses import replace
from typing import Any, BinaryIO, Optional


class WaveStoreError(BaseException):
    """A local failure of the wave spool: temp file I/O or a pickled payload.

    Derived from :class:`BaseException` like ``FotMobTerminated``: a local
    storage failure is never a source observation, so it must escape the
    ordinary per-target failure handlers instead of being committed to the
    manifest as a FotMob failure.  The original error is kept as ``__cause__``.
    """


# Unpickling reports a truncated or foreign payload as EOFError, an AttributeError
# or an ImportError; a value that cannot be pickled raises TypeError or ValueError.
_SPOOL_ERRORS = (OSError, EOFError, pickle.PickleError, AttributeError, ImportError,
                  TypeError, ValueError, IndexError)


class WaveStore:
    """Context-managed append/read spool of pickled values in one temp file.

    The backing file is a single anonymous ``tempfile.TemporaryFile('w+b')``
    opened lazily on the first :meth:`dump`.  Every dump seeks to the end of
    the file first, so reads (via :meth:`load`) and further appends may be
    freely interleaved without invalidating previously returned offsets.

    Local spool failures are not swallowed: they propagate to the caller as
    :class:`WaveStoreError`.  The store is closed explicitly on
    context-manager exit, including when the block raises.  The store is
    single-threaded: only the coordinator reads and writes it, never the
    worker pool.
    """

    def __init__(self) -> None:
        self._file: Optional[BinaryIO] = None

    def _open(self) -> BinaryIO:
        if self._file is None:
            try:
                self._file = tempfile.TemporaryFile("w+b")
            except _SPOOL_ERRORS as exc:
                raise WaveStoreError(f"wave spool cannot be opened: {exc!r}") from exc
        return self._file

    def dump(self, value: Any) -> int:
        """Pickle *value* at the end of the spool and return its offset."""
        file = self._open()
        try:
            file.seek(0, os.SEEK_END)
            offset = file.tell()
            pickle.dump(value, file, protocol=pickle.HIGHEST_PROTOCOL)
        except _SPOOL_ERRORS as exc:
            raise WaveStoreError(f"wave spool write failed: {exc!r}") from exc
        return offset

    def load(self, offset: int) -> Any:
        """Return the exact value previously stored at *offset*."""
        if self._file is None:
            raise ValueError("WaveStore is empty; nothing has been dumped yet")
        try:
            self._file.seek(offset)
            return pickle.load(self._file)
        except _SPOOL_ERRORS as exc:
            raise WaveStoreError(f"wave spool read failed at {offset}: {exc!r}") from exc

    def close(self) -> None:
        """Close the backing file if it was ever opened (idempotent).

        A failure to flush or close the anonymous file is not reported.  The
        spool is discarded anyway, so the failure must neither replace an
        exception that is already unwinding nor fail a run that has finished.
        """
        file, self._file = self._file, None
        if file is not None:
            try:
                file.close()
            except OSError:
                pass

    def __enter__(self) -> "WaveStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False


class WaveMap(MutableMapping):
    """Keyed view of values spooled to one :class:`WaveStore`.

    Plain values are pickled to the store on assignment and only an offset
    per key is kept in memory; reading a key loads the value back from the
    same private file.  Containment checks and iteration are key-only and
    never touch the spool.

    Exception values are supported without pickling arbitrary transport
    exceptions: they are retained in memory with their traceback cleared, so
    reading them back yields the original exception type and message.  Such
    keys have no spool offset; :meth:`offset` raises ``KeyError`` for them.

    :meth:`link` aliases a key to bytes already stored in the same file, so
    a previously dumped value can be reused without a second dump.
    """

    def __init__(self, store: WaveStore) -> None:
        self.store = store
        self._offsets: dict[Any, int] = {}
        self._exceptions: dict[Any, BaseException] = {}

    def __setitem__(self, key: Any, value: Any) -> None:
        if isinstance(value, BaseException):
            self._exceptions[key] = value.with_traceback(None)
            self._offsets.pop(key, None)
            return
        self._offsets[key] = self.store.dump(value)
        self._exceptions.pop(key, None)

    def __getitem__(self, key: Any) -> Any:
        if key in self._exceptions:
            return self._exceptions[key]
        return self.store.load(self._offsets[key])

    def __delitem__(self, key: Any) -> None:
        if key in self._exceptions:
            del self._exceptions[key]
            return
        del self._offsets[key]

    def __contains__(self, key: object) -> bool:
        return key in self._offsets or key in self._exceptions  # key-only

    def __iter__(self) -> Iterator[Any]:
        yield from self._offsets
        yield from self._exceptions

    def __len__(self) -> int:
        return len(self._offsets) + len(self._exceptions)

    def offset(self, key: Any) -> int:
        """Return the spool offset of a dumped value (``KeyError`` otherwise)."""
        return self._offsets[key]

    def link(self, key: Any, offset: int) -> None:
        """Alias *key* to bytes already stored at *offset* in the same file."""
        self._offsets[key] = offset
        self._exceptions.pop(key, None)


class WaveProfiles(Mapping):
    """Mapping view of competition ID -> saved ``FetchResult.data`` payload.

    The whole ``FetchResult`` values stay spooled in the original
    :class:`WaveStore` (keyed by ``str(competition_id)`` in :attr:`fetches`);
    payloads load lazily, one competition at a time.  Membership checks and
    iteration are cheap key-only metadata operations that never load bytes.
    """

    def __init__(self, fetches: WaveMap, store: WaveStore) -> None:
        self.fetches = fetches
        self.store = store

    def __getitem__(self, competition_id: int) -> Any:
        return self.fetches[str(competition_id)].data

    def __contains__(self, competition_id: object) -> bool:
        return str(competition_id) in self.fetches  # key-only

    def __iter__(self) -> Iterator[int]:
        for key in self.fetches:
            yield int(key)

    def __len__(self) -> int:
        return len(self.fetches)


def compact_late_bundle(bundle: Any) -> Any:
    """Return the late-pass projection of a ``SeasonBundle``.

    Keeps the original ``scope``, complete ``matches``, ``teams`` and both
    category lists (``player_categories`` and ``team_categories``); drops
    ``details``, ``capabilities``, ``standings``, ``stages``, ``playoffs``,
    ``json_paths`` and ``issues``.
    """
    return replace(
        bundle,
        details={},
        capabilities={},
        standings=(),
        stages=(),
        playoffs=(),
        json_paths=(),
        issues=(),
    )
