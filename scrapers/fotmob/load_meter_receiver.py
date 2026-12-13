"""HTTP receiver for Trino QueryCompleted events (FotMob load meter, #2126 variant (b)).

Receives one JSON QueryCompletedEvent per POST from the coordinator's
http-event-listener, keeps queries with FotMob SQL or physical table evidence,
and appends them as load_meter snapshot records. Stdlib only; no Trino client,
no credentials, no network egress. A minute heartbeat is written by cron
(load_meter_receiver heartbeat), not by this server.
"""

from __future__ import annotations

import argparse
import codecs
import json
import re
import sys
import threading
from collections import Counter, deque
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Mapping, Sequence

try:
    from scrapers.fotmob import load_meter as meter
except ImportError:  # installed as sibling single-file copies
    import load_meter as meter


MAX_BODY_BYTES = 10 * 1024 * 1024
MAX_STREAM_BODY_BYTES = 128 * 1024 * 1024
MAX_TRACKED_FILES = 256
_STREAM_CHUNK_BYTES = 64 * 1024
_MAX_JSON_DEPTH = 128
_MAX_NUMBER_CHARS = 4096
RECEIVED_VIA = "http_event_listener"


def _event_time(value: Any) -> str | None:
    """Normalize an event timestamp; naive text is UTC, other offsets invalid."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=meter.UTC)
        return meter.utc_text(parsed)
    except ValueError:
        return None


def _io_tables(event: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    """Fully qualified physical names, with the input and output roles preserved."""
    io = event.get("ioMetadata")
    if not isinstance(io, dict):
        return [], []

    def names(entry: Any) -> list[str]:
        result = set()
        entries = entry if isinstance(entry, list) else [entry]
        for item in entries:
            if isinstance(item, dict):
                parts = (item.get("catalogName"), item.get("schema"), item.get("table", item.get("tableName")))
                if all(isinstance(part, str) and part for part in parts):
                    result.add(".".join(parts))
        return sorted(result)

    return names(io.get("inputs")), names(io.get("output"))


def keep_event(event: Mapping[str, Any]) -> bool:
    """Keep SQL candidates and queries with physical FotMob I/O."""
    metadata = event.get("metadata")
    query = metadata.get("query") if isinstance(metadata, dict) else event.get("query")
    if "fotmob_" in str(query or "").lower():
        return True
    inputs, outputs = _io_tables(event)
    return any(meter.is_fotmob_io_table(name) for name in inputs + outputs)


def event_to_snapshot(event: Mapping[str, Any], *, tables: Sequence[str], received_at: str) -> dict[str, Any] | None:
    """Map a QueryCompletedEvent to a grain=snapshot load_meter record.

    Trino 484 posts a nested event: metadata{queryId, query, queryState},
    context{user, source}, ioMetadata{inputs, output}, failureInfo, and the
    three top-level timestamps (createTime, executionStartTime, endTime).
    """
    metadata = event.get("metadata")
    context = event.get("context")
    query_id = metadata.get("queryId") if isinstance(metadata, dict) else None
    query = metadata.get("query") if isinstance(metadata, dict) else None
    state = metadata.get("queryState") if isinstance(metadata, dict) else None
    user = context.get("user") if isinstance(context, dict) else None
    source = context.get("source") if isinstance(context, dict) else None
    failure = event.get("failureInfo")
    error_code = failure.get("errorCode") if isinstance(failure, dict) else None
    if not isinstance(query_id, str) or not query_id or not meter.QUERY_ID_RE.fullmatch(query_id):
        return None
    if not isinstance(query, str) or not query:
        return None
    created = _event_time(event.get("createTime"))
    started = _event_time(event.get("executionStartTime"))
    ended = _event_time(event.get("endTime"))
    if created is None and started is None and ended is None:
        return None
    inputs, outputs = _io_tables(event)
    return {
        "grain": "snapshot", "poll_id": "recv", "query_id": query_id,
        "user": user, "source": source, "query": query,
        "state": state, "created": created, "started": started,
        "ended": ended, "stmt_type": meter.parse_sql(query, tables).stmt_type,
        "error_code": error_code, "observed_at": received_at,
        "io_tables": sorted(set(inputs + outputs)),
        "io_input_tables": sorted({name.lower() for name in inputs}),
        "io_output_tables": sorted({name.lower() for name in outputs}), "received_via": RECEIVED_VIA,
    }


class _StreamMalformed(Exception):
    pass


class _StreamTooLarge(Exception):
    pass


class _StreamTruncated(Exception):
    pass


_SKIP = object()
_KEEP = object()


class _ListSpec:
    __slots__ = ("item_spec",)

    def __init__(self, item_spec: Any):
        self.item_spec = item_spec


class _ObjectOrListSpec:
    __slots__ = ("item_spec",)

    def __init__(self, item_spec: Any):
        self.item_spec = item_spec


_IO_ENTRY_SPEC: dict[str, Any] = {
    "catalogName": _KEEP,
    "schema": _KEEP,
    "table": _KEEP,
    "tableName": _KEEP,
}
_EVENT_PROJECTION: dict[str, Any] = {
    "metadata": {
        "queryId": _KEEP,
        "query": _KEEP,
        "queryState": _KEEP,
        "complete": _KEEP,
    },
    "query": _KEEP,
    "context": {
        "user": _KEEP,
        "source": _KEEP,
    },
    "ioMetadata": {
        "inputs": _ListSpec(_IO_ENTRY_SPEC),
        "output": _ObjectOrListSpec(_IO_ENTRY_SPEC),
    },
    "statistics": {
        "complete": _KEEP,
    },
    "failureInfo": {
        "errorCode": _KEEP,
    },
    "createTime": _KEEP,
    "executionStartTime": _KEEP,
    "endTime": _KEEP,
}

_JSON_WS_RUN = re.compile(r"[ \t\r\n]+")
_JSON_STR_RUN = re.compile(r'[^"\\\x00-\x1f]+')
_JSON_NUM_RE = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
_JSON_NUM_CHARS = frozenset("0123456789eE+-.")
_JSON_HEX_CHARS = frozenset("0123456789abcdefABCDEF")
_JSON_SIMPLE_ESCAPES = frozenset('"\\/bfnrt')


class _JsonStreamProjector:
    """Streaming RFC 8259 JSON parser that projects only meter-used fields.

    Oversized Trino QueryCompletedEvent payloads (>MAX_BODY_BYTES) are bloated by
    metadata.plan/jsonPlan/payload and statistics.operatorSummaries, which neither
    FotMob nor ClubElo reads. Validating and discarding skipped subtrees on the fly
    keeps peak memory bounded by max_projected_bytes without weakening DQ.
    """

    def __init__(self, stream: Any, length: int, *, max_projected_bytes: int = MAX_BODY_BYTES):
        self.stream = stream
        self.remaining = length
        self.max_projected_bytes = max_projected_bytes
        self.projected_bytes = 0
        self.decoder = codecs.getincrementaldecoder("utf-8")("strict")
        self.buf = ""
        self.pos = 0
        self.eof = False
        self.truncated = False

    def _charge(self, amount: int) -> None:
        self.projected_bytes += amount
        if self.projected_bytes > self.max_projected_bytes:
            raise _StreamTooLarge()

    def _refill(self) -> bool:
        while self.pos >= len(self.buf) and not self.eof:
            if self.remaining <= 0:
                tail = self.decoder.decode(b"", final=True)
                self.eof = True
                if tail:
                    self.buf = tail
                    self.pos = 0
                    return True
                return False
            want = min(self.remaining, _STREAM_CHUNK_BYTES)
            raw = self.stream.read(want)
            if not raw:
                self.truncated = True
                self.eof = True
                raise _StreamTruncated()
            self.remaining -= len(raw)
            text = self.decoder.decode(raw, final=(self.remaining == 0))
            if self.remaining == 0:
                self.eof = True
            if text:
                self.buf = text
                self.pos = 0
                return True
        return self.pos < len(self.buf)

    def _peek(self) -> str | None:
        if self.pos < len(self.buf) or self._refill():
            return self.buf[self.pos]
        return None

    def _next_char(self) -> str:
        ch = self._peek()
        if ch is None:
            raise _StreamMalformed()
        self.pos += 1
        return ch

    def _skip_ws(self) -> None:
        while True:
            match = _JSON_WS_RUN.match(self.buf, self.pos)
            if match is not None:
                self.pos = match.end()
            if self.pos < len(self.buf):
                return
            if not self._refill():
                return

    def _consume_literal(self, expected: str) -> None:
        for want in expected:
            if self._next_char() != want:
                raise _StreamMalformed()

    def _read_string(self, *, keep: bool, max_raw: int | None = None) -> str | None:
        parts: list[str] | None = [] if keep else None
        raw_len = 0
        if keep and max_raw is None:
            self._charge(2)
        while True:
            match = _JSON_STR_RUN.match(self.buf, self.pos)
            if match is not None:
                start, end = match.span()
                self.pos = end
                if parts is not None:
                    span_len = end - start
                    if max_raw is not None and raw_len + span_len > max_raw:
                        parts = None
                    else:
                        if max_raw is None:
                            self._charge(span_len)
                        raw_len += span_len
                        parts.append(self.buf[start:end])
            if self.pos >= len(self.buf):
                if not self._refill():
                    raise _StreamMalformed()
                continue
            ch = self.buf[self.pos]
            if ch == '"':
                self.pos += 1
                if parts is None:
                    return None
                return json.loads('"' + "".join(parts) + '"')
            if ch == "\\":
                self.pos += 1
                esc = self._next_char()
                if esc in _JSON_SIMPLE_ESCAPES:
                    token = "\\" + esc
                elif esc == "u":
                    digits = [self._next_char() for _ in range(4)]
                    if not all(d in _JSON_HEX_CHARS for d in digits):
                        raise _StreamMalformed()
                    token = "\\u" + "".join(digits)
                else:
                    raise _StreamMalformed()
                if parts is not None:
                    if max_raw is not None and raw_len + len(token) > max_raw:
                        parts = None
                    else:
                        if max_raw is None:
                            self._charge(len(token))
                        raw_len += len(token)
                        parts.append(token)
                continue
            raise _StreamMalformed()

    def _parse_number(self, *, keep: bool) -> Any:
        chars: list[str] = []
        while True:
            ch = self._peek()
            if ch is None or ch not in _JSON_NUM_CHARS:
                break
            self.pos += 1
            if len(chars) >= _MAX_NUMBER_CHARS:
                raise _StreamMalformed()
            chars.append(ch)
        token = "".join(chars)
        if not _JSON_NUM_RE.fullmatch(token):
            raise _StreamMalformed()
        if not keep:
            return None
        self._charge(len(token) + 2)
        return json.loads(token)

    def _parse_object(self, spec: Any, depth: int) -> dict[str, Any] | None:
        if depth > _MAX_JSON_DEPTH:
            raise _StreamMalformed()
        keep_obj = spec is not _SKIP
        result: dict[str, Any] | None = {} if keep_obj else None
        if keep_obj:
            self._charge(2)
        max_key_raw = (max((len(k) for k in spec), default=0) * 6) if isinstance(spec, dict) else None
        self._skip_ws()
        if self._peek() == "}":
            self.pos += 1
            return result
        while True:
            if self._next_char() != '"':
                raise _StreamMalformed()
            key = self._read_string(keep=keep_obj, max_raw=max_key_raw)
            self._skip_ws()
            if self._next_char() != ":":
                raise _StreamMalformed()
            if spec is _SKIP:
                val_spec = _SKIP
            elif spec is _KEEP:
                val_spec = _KEEP
            else:
                val_spec = spec.get(key, _SKIP) if key is not None else _SKIP
            value = self._parse_value(val_spec, depth)
            if result is not None and val_spec is not _SKIP and key is not None:
                if max_key_raw is not None:
                    self._charge(len(key) + 4)
                result[key] = value
            self._skip_ws()
            sep = self._next_char()
            if sep == ",":
                self._skip_ws()
                continue
            if sep == "}":
                return result
            raise _StreamMalformed()

    def _parse_array(self, item_spec: Any, depth: int) -> list[Any] | None:
        if depth > _MAX_JSON_DEPTH:
            raise _StreamMalformed()
        keep_arr = item_spec is not _SKIP
        result: list[Any] | None = [] if keep_arr else None
        if keep_arr:
            self._charge(2)
        self._skip_ws()
        if self._peek() == "]":
            self.pos += 1
            return result
        while True:
            value = self._parse_value(item_spec, depth)
            if result is not None:
                result.append(value)
            self._skip_ws()
            sep = self._next_char()
            if sep == ",":
                self._skip_ws()
                continue
            if sep == "]":
                return result
            raise _StreamMalformed()

    def _parse_value(self, spec: Any, depth: int) -> Any:
        self._skip_ws()
        ch = self._peek()
        if ch is None:
            raise _StreamMalformed()
        if ch == "{":
            self.pos += 1
            if isinstance(spec, _ObjectOrListSpec):
                obj_spec = spec.item_spec
            elif isinstance(spec, _ListSpec):
                obj_spec = _KEEP
            else:
                obj_spec = spec
            return self._parse_object(obj_spec, depth + 1)
        if ch == "[":
            self.pos += 1
            if isinstance(spec, (_ListSpec, _ObjectOrListSpec)):
                arr_spec = spec.item_spec
            elif spec is _SKIP:
                arr_spec = _SKIP
            else:
                arr_spec = _KEEP
            return self._parse_array(arr_spec, depth + 1)
        if ch == '"':
            self.pos += 1
            return self._read_string(keep=(spec is not _SKIP))
        if ch == "t":
            self._consume_literal("true")
            if spec is not _SKIP:
                self._charge(4)
                return True
            return None
        if ch == "f":
            self._consume_literal("false")
            if spec is not _SKIP:
                self._charge(5)
                return False
            return None
        if ch == "n":
            self._consume_literal("null")
            if spec is not _SKIP:
                self._charge(4)
            return None
        if ch in "-0123456789":
            return self._parse_number(keep=(spec is not _SKIP))
        raise _StreamMalformed()

    def parse_root(self) -> dict[str, Any]:
        self._skip_ws()
        if self._peek() != "{":
            raise _StreamMalformed()
        self.pos += 1
        event = self._parse_object(_EVENT_PROJECTION, 1)
        self._skip_ws()
        if self._peek() is not None:
            raise _StreamMalformed()
        assert event is not None
        return event


def _decode_stream(
    stream: Any,
    length: int,
    *,
    max_stream_bytes: int = MAX_STREAM_BODY_BYTES,
    max_projected_bytes: int = MAX_BODY_BYTES,
) -> tuple[dict | None, str, bool]:
    if length > max_stream_bytes:
        return None, "too_large", False
    if length <= 0:
        return None, "malformed", False
    projector = _JsonStreamProjector(stream, length, max_projected_bytes=max_projected_bytes)
    try:
        return projector.parse_root(), "", False
    except _StreamTruncated:
        return None, "malformed", True
    except _StreamTooLarge:
        return None, "too_large", False
    except (_StreamMalformed, UnicodeDecodeError, ValueError):
        return None, "malformed", projector.truncated


def _decode(body: bytes) -> tuple[dict | None, str]:
    if len(body) > MAX_BODY_BYTES:
        return None, "too_large"
    try:
        event = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None, "malformed"
    if not isinstance(event, dict):
        return None, "malformed"
    return event, ""


def _primary(event, error, tables, received_at):
    if event is None:
        return [], error
    if not keep_event(event):
        return [], "filtered"
    record = event_to_snapshot(event, tables=tables, received_at=received_at)
    return ([record] if record is not None else []), "kept"


def handle_post_body(body: bytes, *, tables: Sequence[str], received_at: str) -> tuple[list[dict[str, Any]], str]:
    """Return kept snapshot records plus one of kept/filtered/malformed/too_large."""
    event, error = _decode(body)
    return _primary(event, error, tables, received_at)


def _clubelo_module():
    try:
        from deploy.clubelo import trino_load_meter
    except ImportError:  # standalone host installation
        import trino_load_meter
    return trino_load_meter


def _sofascore_module():
    try:
        from deploy.sofascore import trino_load_meter as sofascore_trino_load_meter
    except ImportError:  # standalone host installation
        import sofascore_trino_load_meter
    return sofascore_trino_load_meter


def append_records(root: Path, records: Sequence[Mapping[str, Any]], *, now: datetime, tag: str = "recv") -> Path:
    """Atomically append records as one raw JSONL artifact, then rotate."""
    directory = root / "raw"
    directory.mkdir(parents=True, exist_ok=True)
    stamp = now.strftime("%Y%m%d-%H%M%S")
    suffix = ""
    while True:
        path = directory / f"{stamp}-{tag}{suffix}.jsonl"
        if not path.exists():
            break
        suffix = str(int(suffix or "0") + 1)
    content = "".join(json.dumps(record, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n" for record in records)
    meter._atomic_write(path, content)
    meter._rotate(root, now)
    return path


def build_heartbeat(*, root_tables: Sequence[str], poll_interval_s: int = 60,
                     window_start: str, window_end: str, status: str = "ok",
                     producer_variant: str = "event_listener_http",
                     discovered_tables: Sequence[str]) -> dict[str, Any]:
    """Minute heartbeat for the event-listener variant; windows are half-open."""
    return {
        "grain": "heartbeat",
        "poll_id": window_end[:16].replace("-", "").replace("T", "_").replace(":", ""),
        "polled_at": window_end, "window_start": window_start, "window_end": window_end,
        "poll_interval_s": poll_interval_s, "producer_variant": producer_variant,
        "watermark_ok": True, "n5_measurable": True, "status": status,
        "gap_reason": None if status == "ok" else "producer_down",
        "discovered_tables": meter.discovered_tables([*root_tables, *discovered_tables]),
    }


class EventReceiver:
    """Counter state and POST processing; the HTTP layer is a thin adapter."""

    def __init__(self, root: Path, tables_cache: Path | None = None, *, clubelo_root: Path | None = None,
                 clubelo_monitor_user: str | None = None, sofascore_root: Path | None = None,
                 sofascore_monitor_user: str | None = None):
        self.root = Path(root)
        self.tables_cache = Path(tables_cache) if tables_cache is not None else None
        self._lock = threading.Lock()
        self._cache_mtime: int | None = None
        self._cache_tables: list[str] = []
        self.kept_total = 0
        self.filtered_total = 0
        self.malformed_total = 0
        self.last_event_at: str | None = None
        self.files: deque[str] = deque(maxlen=MAX_TRACKED_FILES)
        self.clubelo_enabled = clubelo_root is not None
        self._clubelo_lock = threading.Lock()
        self._clubelo_pending = Counter()
        self._clubelo = None
        if self.clubelo_enabled:
            try:
                self._clubelo = _clubelo_module().Sink(clubelo_root, clubelo_monitor_user)
            except Exception as exc:
                print(f"clubelo_meter: {type(exc).__name__}", file=sys.stderr)
        self.sofascore_enabled = sofascore_root is not None
        self._sofascore_lock = threading.Lock()
        self._sofascore_pending = Counter()
        self._sofascore = None
        if self.sofascore_enabled:
            try:
                self._sofascore = _sofascore_module().Sink(sofascore_root, sofascore_monitor_user)
            except Exception as exc:
                print(f"sofascore_meter: {type(exc).__name__}", file=sys.stderr)

    def _has_side_sinks(self) -> bool:
        return self._clubelo is not None or self._sofascore is not None

    def tables(self) -> list[str]:
        if self.tables_cache is None:
            return []
        try:
            mtime = self.tables_cache.stat().st_mtime_ns
            if mtime != self._cache_mtime:
                payload = json.loads(self.tables_cache.read_text(encoding="utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("expected a JSON object")
                self._cache_tables = [str(name) for name in payload.get("discovered_tables", [])]
                self._cache_mtime = mtime
        except (OSError, ValueError, AttributeError, TypeError):
            self._cache_mtime = None  # retry on the next POST; keep the last good list
        return list(self._cache_tables)

    def _record_primary(self, event, error, received_at):
        with self._lock:
            tables = self.tables()
        records, outcome = _primary(event, error, tables, received_at)
        with self._lock:
            if outcome == "kept":
                self.kept_total += 1
                self.last_event_at = received_at
                if records:
                    path = append_records(self.root, records, now=datetime.now(meter.UTC))
                    self.files.append(path.name)
            elif outcome == "filtered":
                self.filtered_total += 1
            else:
                self.malformed_total += 1
        return outcome, event

    def _primary_post(self, body, received_at, *, has_side_sinks: bool | None = None):
        event = None
        if has_side_sinks is None:
            has_side_sinks = self._has_side_sinks()
        if not has_side_sinks:
            with self._lock:
                tables = self.tables()
            records, outcome = handle_post_body(body, tables=tables, received_at=received_at)
            with self._lock:
                if outcome == "kept":
                    self.kept_total += 1
                    self.last_event_at = received_at
                    if records:
                        path = append_records(self.root, records, now=datetime.now(meter.UTC))
                        self.files.append(path.name)
                elif outcome == "filtered":
                    self.filtered_total += 1
                else:
                    self.malformed_total += 1
            return outcome, event
        event, error = _decode(body)
        return self._record_primary(event, error, received_at)

    @staticmethod
    def _release_pending(lock: threading.Lock, pending: Counter, minute: int) -> None:
        with lock:
            pending[minute] -= 1
            if not pending[minute]:
                del pending[minute]

    @staticmethod
    def _deliver_to_sink(sink, gap_fn, event, received, received_at, *, truncated: bool) -> None:
        if truncated:
            gap_fn(received_at)
        else:
            try:
                sink.capture(event, received.isoformat())
            except Exception:
                gap_fn(received_at)

    @contextmanager
    def _delivery(self, body, truncated=False):
        received = datetime.now(meter.UTC)
        received_at = meter.utc_text(received)
        clubelo = self._clubelo
        sofascore = self._sofascore
        if clubelo is None and sofascore is None:
            outcome, _ = self._primary_post(body, received_at, has_side_sinks=False)
            yield outcome, 201
            return
        minute = int(received.replace(second=0, microsecond=0).timestamp())
        clubelo_held = clubelo is not None
        sofascore_held = sofascore is not None
        if clubelo_held:
            with self._clubelo_lock:
                self._clubelo_pending[minute] += 1
        if sofascore_held:
            with self._sofascore_lock:
                self._sofascore_pending[minute] += 1
        try:
            outcome, event = self._primary_post(body, received_at, has_side_sinks=True)
            try:
                yield outcome, 201  # HTTP acknowledges the persisted primary result here.
            finally:
                if clubelo_held:
                    try:
                        self._deliver_to_sink(clubelo, self._clubelo_gap, event, received, received_at, truncated=truncated)
                    finally:
                        clubelo_held = False
                        self._release_pending(self._clubelo_lock, self._clubelo_pending, minute)
                if sofascore_held:
                    try:
                        self._deliver_to_sink(sofascore, self._sofascore_gap, event, received, received_at, truncated=truncated)
                    finally:
                        sofascore_held = False
                        self._release_pending(self._sofascore_lock, self._sofascore_pending, minute)
        finally:
            if clubelo_held:
                self._release_pending(self._clubelo_lock, self._clubelo_pending, minute)
            if sofascore_held:
                self._release_pending(self._sofascore_lock, self._sofascore_pending, minute)

    @contextmanager
    def _delivery_stream(self, stream: Any, length: int):
        received = datetime.now(meter.UTC)
        received_at = meter.utc_text(received)
        clubelo = self._clubelo
        sofascore = self._sofascore
        if clubelo is None and sofascore is None:
            event, error, truncated = _decode_stream(stream, length)
            if truncated:
                event, error = None, "malformed"
            outcome, _ = self._record_primary(event, error, received_at)
            yield outcome, 201
            return
        minute = int(received.replace(second=0, microsecond=0).timestamp())
        clubelo_held = clubelo is not None
        sofascore_held = sofascore is not None
        if clubelo_held:
            with self._clubelo_lock:
                self._clubelo_pending[minute] += 1
        if sofascore_held:
            with self._sofascore_lock:
                self._sofascore_pending[minute] += 1
        try:
            event, error, truncated = _decode_stream(stream, length)
            if truncated:
                event, error = None, "malformed"
            outcome, event = self._record_primary(event, error, received_at)
            try:
                yield outcome, 201  # HTTP acknowledges the persisted primary result here.
            finally:
                if clubelo_held:
                    try:
                        self._deliver_to_sink(clubelo, self._clubelo_gap, event, received, received_at, truncated=truncated)
                    finally:
                        clubelo_held = False
                        self._release_pending(self._clubelo_lock, self._clubelo_pending, minute)
                if sofascore_held:
                    try:
                        self._deliver_to_sink(sofascore, self._sofascore_gap, event, received, received_at, truncated=truncated)
                    finally:
                        sofascore_held = False
                        self._release_pending(self._sofascore_lock, self._sofascore_pending, minute)
        finally:
            if clubelo_held:
                self._release_pending(self._clubelo_lock, self._clubelo_pending, minute)
            if sofascore_held:
                self._release_pending(self._sofascore_lock, self._sofascore_pending, minute)

    def post(self, body: bytes) -> tuple[str, int]:
        with self._delivery(body) as result:
            return result

    def post_stream(self, stream: Any, length: int) -> tuple[str, int]:
        with self._delivery_stream(stream, length) as result:
            return result

    def _clubelo_gap(self, received_at):
        if self._clubelo is not None:
            try:
                self._clubelo.gap(received_at)
            except Exception:
                self._clubelo.disable()

    def _sofascore_gap(self, received_at):
        if self._sofascore is not None:
            try:
                self._sofascore.gap(received_at)
            except Exception:
                self._sofascore.disable()

    def dropped(self):
        received_at = meter.utc_text(datetime.now(meter.UTC))
        self._clubelo_gap(received_at)
        self._sofascore_gap(received_at)

    def clubelo_health(self):
        with self._clubelo_lock:
            if self._clubelo is None:
                return {"enabled": self.clubelo_enabled, "ready": False}
            health = self._clubelo.health()
            # A request in the new minute can overlap the heartbeat for the
            # previous one. Withhold only minutes still being processed.
            health["event_minutes"] = [m for m in health["event_minutes"] if m not in self._clubelo_pending]
            return health

    def sofascore_health(self):
        with self._sofascore_lock:
            if self._sofascore is None:
                return {"enabled": self.sofascore_enabled, "ready": False}
            health = self._sofascore.health()
            health["event_minutes"] = [m for m in health["event_minutes"] if m not in self._sofascore_pending]
            return health

    def health(self) -> dict[str, Any]:
        with self._lock:
            return {"status": "ok", "kept_total": self.kept_total, "filtered_total": self.filtered_total,
                    "malformed_total": self.malformed_total, "last_event_at": self.last_event_at,
                    "files": list(self.files)}


class _PostHandler(BaseHTTPRequestHandler):
    receiver: EventReceiver

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_POST(self) -> None:
        shared = bool(getattr(self.receiver, "clubelo_enabled", False)
                      or getattr(self.receiver, "sofascore_enabled", False))
        with ExitStack() as delivery:
            try:
                length = int(self.headers.get("Content-Length") or 0)
                if length > MAX_BODY_BYTES:
                    if shared:
                        _, code = delivery.enter_context(self.receiver._delivery_stream(self.rfile, length))
                    else:
                        _, code = self.receiver.post_stream(self.rfile, length)
                else:
                    body = self.rfile.read(length) if length > 0 else b""
                    if shared:
                        truncated = length > 0 and len(body) < length
                        _, code = delivery.enter_context(self.receiver._delivery(body, truncated))
                    else:
                        _, code = self.receiver.post(body)
            except Exception:
                if shared:
                    delivery.callback(self.receiver.dropped)
                code = 500
            self.send_response(code)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_GET(self) -> None:
        if self.path == "/clubelo-healthz" and getattr(self.receiver, "clubelo_enabled", False):
            health = self.receiver.clubelo_health()
        elif self.path == "/sofascore-healthz" and getattr(self.receiver, "sofascore_enabled", False):
            health = self.receiver.sofascore_health()
        elif self.path == "/healthz":
            health = self.receiver.health()
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        payload = json.dumps(health, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def _serve(receiver: EventReceiver, host: str, port: int) -> None:
    handler = type("ReceiverHandler", (_PostHandler,), {"receiver": receiver})
    server = ThreadingHTTPServer((host, port), handler)
    if receiver._clubelo is not None:
        receiver._clubelo.activate()
    if receiver._sofascore is not None:
        receiver._sofascore.activate()
    print(f"fotmob_load_meter_receiver: {host}:{port} root={receiver.root}", file=sys.stderr)
    try:
        server.serve_forever()
    finally:
        server.server_close()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--root", type=Path, default=meter.DEFAULT_ROOT)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=4849)
    serve.add_argument("--tables-cache", type=Path)
    serve.add_argument("--clubelo-root", type=Path)
    serve.add_argument("--clubelo-monitor-user", help="verified dedicated read-only monitor principal")
    serve.add_argument("--sofascore-root", type=Path)
    serve.add_argument("--sofascore-monitor-user", help="verified dedicated read-only monitor principal")
    beat = commands.add_parser("heartbeat")
    beat.add_argument("--root", type=Path, default=meter.DEFAULT_ROOT)
    beat.add_argument("--discovered", type=Path, required=True)
    beat.add_argument("--status", choices=("ok", "down"), default="ok")
    beat.add_argument("--window-end")
    beat.add_argument("--clubelo-root", type=Path)
    beat.add_argument("--clubelo-health-url", default="http://127.0.0.1:4849/clubelo-healthz")
    beat.add_argument("--sofascore-root", type=Path)
    beat.add_argument("--sofascore-health-url", default="http://127.0.0.1:4849/sofascore-healthz")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "serve":
            _serve(EventReceiver(args.root, args.tables_cache, clubelo_root=args.clubelo_root,
                                 clubelo_monitor_user=args.clubelo_monitor_user,
                                 sofascore_root=args.sofascore_root,
                                 sofascore_monitor_user=args.sofascore_monitor_user), args.host, args.port)
            return 0
        end = meter.utc_datetime(args.window_end) if args.window_end else datetime.now(meter.UTC).replace(microsecond=0)
        payload = json.loads(args.discovered.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("expected a JSON object")
        beat = build_heartbeat(root_tables=[], window_start=meter.utc_text(end - timedelta(seconds=120)),
                               window_end=meter.utc_text(end), status=args.status,
                               discovered_tables=payload.get("discovered_tables", []))
        path = append_records(args.root, [beat], now=end, tag="hb")
        print(meter.json_text({"raw_file": str(path), "status": beat["status"]}), end="")
        if args.clubelo_root is not None:
            try:
                _clubelo_module().heartbeat(args.clubelo_root, end, args.status, args.clubelo_health_url)
            except Exception as exc:
                print(f"clubelo_heartbeat: {type(exc).__name__}", file=sys.stderr)
        if args.sofascore_root is not None:
            try:
                _sofascore_module().heartbeat(args.sofascore_root, end, args.status, args.sofascore_health_url)
            except Exception as exc:
                print(f"sofascore_heartbeat: {type(exc).__name__}", file=sys.stderr)
        return 0
    except Exception as exc:
        # Raw exception text can contain HTTP headers, credentials or SQL.
        print(f"fotmob_load_meter_receiver: {type(exc).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
