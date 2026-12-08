"""Resource lifecycle guards ensuring handles close without masking primary errors."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Callable, Iterator, TypeVar

T = TypeVar("T")


@contextmanager
def managed_resource(resource: T, *, close_attr: str = "close") -> Iterator[T]:
    """Yield *resource* and close it on exit without masking an in-flight exception."""
    body_failed = False
    try:
        yield resource
    except BaseException:
        body_failed = True
        raise
    finally:
        closer = getattr(resource, close_attr, None)
        if callable(closer):
            try:
                closer()
            except Exception:
                if not body_failed:
                    raise


@contextmanager
def managed_cursor(conn: Any) -> Iterator[Any]:
    """Open a DB cursor from *conn* and ensure it closes reliably."""
    cursor = conn.cursor()
    with managed_resource(cursor) as guarded:
        yield guarded


@contextmanager
def managed_connection(factory: Callable[..., T], *args: Any, **kwargs: Any) -> Iterator[T]:
    """Construct a connection via *factory* and ensure it closes reliably."""
    conn = factory(*args, **kwargs)
    with managed_resource(conn) as guarded:
        yield guarded
