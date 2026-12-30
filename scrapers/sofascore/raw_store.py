"""Durable, content-addressed raw storage for SofaScore JSON responses.

The capture engine writes the *exact HTTP response bytes* here before parsing or
touching Iceberg.  A small target pointer makes endpoint resume cheap, while the
immutable gzip blob makes every response replayable without source access.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import re
import threading
import uuid
import zlib
from collections import OrderedDict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Mapping, Optional
from urllib.parse import urlparse

from pyarrow import fs

from scrapers.base.safe_raw import validate_path_segment


RAW_MANIFEST_VERSION = "sofascore-raw-v1"
FETCHER_VERSION = "sofascore-capture-engine-v1"
MAX_RAW_DECODED_BYTES = 64 * 1024 * 1024
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class RawStoreError(RuntimeError):
    """Base class for raw-store failures."""


class RawPayloadNotFound(RawStoreError):
    """No committed pointer or immutable blob exists for a target."""


class RawPayloadCorrupt(RawStoreError):
    """Stored bytes do not match their committed metadata."""


class RawPayloadSchemaError(RawStoreError):
    """Stored response is not valid JSON."""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _required(value: object, name: str) -> str:
    normalized = str(value).strip()
    if not normalized:
        raise ValueError(f"{name} must not be empty")
    return normalized


@dataclass(frozen=True)
class PayloadTarget:
    """Natural identity of one SofaScore endpoint response."""

    source_tournament_id: str
    source_season_id: str
    target_type: str
    target_id: str
    endpoint: str
    freshness_key: str

    def __post_init__(self) -> None:
        for name in (
            "source_tournament_id",
            "source_season_id",
            "target_type",
            "target_id",
            "endpoint",
            "freshness_key",
        ):
            object.__setattr__(self, name, _required(getattr(self, name), name))


@dataclass(frozen=True)
class RawPayloadRecord:
    manifest_version: str
    source: str
    source_tournament_id: str
    source_season_id: str
    target_type: str
    target_id: str
    endpoint: str
    freshness_key: str
    request_url: str
    http_status: int
    response_headers: Mapping[str, str]
    content_type: Optional[str]
    content_hash: str
    hash_algorithm: str
    blob_key: str
    compression: str
    fetched_at: str
    fetcher_version: str
    decoded_bytes: int
    encoded_bytes: int

    @property
    def target(self) -> PayloadTarget:
        return PayloadTarget(
            source_tournament_id=self.source_tournament_id,
            source_season_id=self.source_season_id,
            target_type=self.target_type,
            target_id=self.target_id,
            endpoint=self.endpoint,
            freshness_key=self.freshness_key,
        )


class RawPayloadStore:
    """Content-addressed gzip blobs and atomic JSON target pointers."""

    _MAX_CACHED_BLOBS = 2048
    _MAX_CACHED_BYTES = 64 * 1024 * 1024
    _MAX_CACHED_POINTERS = 4096

    def __init__(self, filesystem: fs.FileSystem, root: str) -> None:
        self.filesystem = filesystem
        self.root = root.strip("/") if not root.startswith("/") else root.rstrip("/")
        self._cache_lock = threading.Lock()
        self._blob_cache: OrderedDict[str, bytes] = OrderedDict()
        self._cached_bytes = 0
        self._pointer_cache: OrderedDict[str, RawPayloadRecord] = OrderedDict()

    def _evict_key(self, relative: str) -> None:
        with self._cache_lock:
            removed = self._blob_cache.pop(relative, None)
            if removed is not None:
                self._cached_bytes -= len(removed)
            if relative.startswith("targets/"):
                self._pointer_cache.pop(relative, None)

    def _get_cached_blob(self, blob_key: str) -> Optional[bytes]:
        with self._cache_lock:
            body = self._blob_cache.get(blob_key)
            if body is not None:
                self._blob_cache.move_to_end(blob_key)
            return body

    def _put_cached_blob(self, blob_key: str, body: bytes) -> None:
        if len(body) > self._MAX_CACHED_BYTES // 4:
            return
        with self._cache_lock:
            old = self._blob_cache.pop(blob_key, None)
            if old is not None:
                self._cached_bytes -= len(old)
            while self._blob_cache and (
                len(self._blob_cache) >= self._MAX_CACHED_BLOBS
                or self._cached_bytes + len(body) > self._MAX_CACHED_BYTES
            ):
                _, evicted = self._blob_cache.popitem(last=False)
                self._cached_bytes -= len(evicted)
            self._blob_cache[blob_key] = body
            self._cached_bytes += len(body)

    def _get_cached_pointer(self, pointer_key: str) -> Optional[RawPayloadRecord]:
        with self._cache_lock:
            record = self._pointer_cache.get(pointer_key)
            if record is not None:
                self._pointer_cache.move_to_end(pointer_key)
            return record

    def _put_cached_pointer(self, pointer_key: str, record: RawPayloadRecord) -> None:
        with self._cache_lock:
            self._pointer_cache.pop(pointer_key, None)
            while len(self._pointer_cache) >= self._MAX_CACHED_POINTERS:
                self._pointer_cache.popitem(last=False)
            self._pointer_cache[pointer_key] = record

    @classmethod
    def from_uri(cls, uri: str) -> "RawPayloadStore":
        parsed = urlparse(uri)
        if parsed.scheme == "s3":
            if not parsed.netloc:
                raise ValueError("S3 raw-store URI must contain a bucket")
            filesystem = fs.S3FileSystem(
                access_key=os.environ.get("S3_ACCESS_KEY"),
                secret_key=os.environ.get("S3_SECRET_KEY"),
                endpoint_override=os.environ.get(
                    "SOFASCORE_RAW_S3_ENDPOINT", "seaweedfs:8333"
                ),
                scheme=os.environ.get("SOFASCORE_RAW_S3_SCHEME", "http"),
                region=os.environ.get("SOFASCORE_RAW_S3_REGION", "us-east-1"),
                background_writes=False,
            )
            root = f"{parsed.netloc}/{parsed.path.lstrip('/')}".rstrip("/")
            return cls(filesystem, root)
        filesystem, root = fs.FileSystem.from_uri(uri)
        return cls(filesystem, root.rstrip("/"))

    @classmethod
    def from_env(cls, *, optional: bool = True) -> Optional["RawPayloadStore"]:
        uri = os.environ.get("SOFASCORE_RAW_STORE_URI", "").strip()
        if not uri:
            if optional:
                return None
            raise RawStoreError("SOFASCORE_RAW_STORE_URI is required")
        return cls.from_uri(uri)

    @staticmethod
    def _safe_component(value: object) -> str:
        raw = _required(value, "path component").encode("utf-8")
        return "".join(
            chr(byte)
            if (
                ord("a") <= byte <= ord("z")
                or ord("A") <= byte <= ord("Z")
                or ord("0") <= byte <= ord("9")
                or byte in {ord("-"), ord("_")}
            )
            else f"%{byte:02X}"
            for byte in raw
        )

    def _path(self, relative: str) -> str:
        # Keys are built from digests and encoded components; reject any
        # empty, '.', '..' or control-character segment before joining.
        segments = [
            validate_path_segment(part, name="raw key segment")
            for part in relative.split("/")
        ]
        return str(PurePosixPath(self.root).joinpath(*segments))

    def _exists(self, relative: str) -> bool:
        return self.filesystem.get_file_info(self._path(relative)).type != fs.FileType.NotFound

    def _read_bytes(self, relative: str) -> bytes:
        path = self._path(relative)
        try:
            with self.filesystem.open_input_file(path) as stream:
                return stream.read()
        except FileNotFoundError:
            raise RawPayloadNotFound(f"Raw object not found: {relative}") from None

    def _write_bytes(self, relative: str, payload: bytes) -> None:
        self._evict_key(relative)
        path = self._path(relative)
        self.filesystem.create_dir(str(PurePosixPath(path).parent), recursive=True)
        with self.filesystem.open_output_stream(path, compression=None) as stream:
            stream.write(payload)
        self._evict_key(relative)

    def _write_json_atomic(self, relative: str, payload: Mapping[str, object]) -> None:
        self._evict_key(relative)
        rendered = json.dumps(
            payload, ensure_ascii=False, indent=2, sort_keys=True
        ).encode("utf-8") + b"\n"
        if not isinstance(self.filesystem, fs.LocalFileSystem):
            # Object-store PutObject visibility is atomic; never expose a partial body.
            self._write_bytes(relative, rendered)
            return
        path = self._path(relative)
        self.filesystem.create_dir(str(PurePosixPath(path).parent), recursive=True)
        temporary = f"{path}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
        try:
            with self.filesystem.open_output_stream(temporary, compression=None) as stream:
                stream.write(rendered)
            os.replace(temporary, path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
            self._evict_key(relative)

    def _read_json(self, relative: str) -> dict:
        try:
            value = json.loads(self._read_bytes(relative).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RawPayloadCorrupt(f"Invalid raw manifest: {relative}") from exc
        if not isinstance(value, dict):
            raise RawPayloadCorrupt(f"Raw manifest is not an object: {relative}")
        return value

    @classmethod
    def target_pointer_key(cls, target: PayloadTarget) -> str:
        parts = (
            target.source_tournament_id,
            target.source_season_id,
            target.target_type,
            target.target_id,
            target.endpoint,
            target.freshness_key,
        )
        return "targets/" + "/".join(cls._safe_component(p) for p in parts) + ".json"

    @staticmethod
    def blob_key(content_hash: str) -> str:
        return f"blobs/sha256/{content_hash[:2]}/{content_hash}.json.gz"

    def has_payload(self, target: PayloadTarget) -> bool:
        return self._exists(self.target_pointer_key(target))

    def store_bytes(
        self,
        target: PayloadTarget,
        body: bytes,
        *,
        request_url: str,
        http_status: int,
        response_headers: Optional[Mapping[str, object]] = None,
        fetched_at: Optional[str] = None,
        fetcher_version: str = FETCHER_VERSION,
    ) -> RawPayloadRecord:
        """Commit exact response bytes; the target pointer is written last."""
        if not isinstance(body, bytes):
            raise TypeError("body must be bytes so exact response bytes are preserved")
        headers = {
            str(key).lower(): str(value)
            for key, value in (response_headers or {}).items()
        }
        content_hash = hashlib.sha256(body).hexdigest()
        blob_key = self.blob_key(content_hash)
        encoded = gzip.compress(body, compresslevel=6, mtime=0)
        if not self._exists(blob_key):
            self._write_bytes(blob_key, encoded)
        record = RawPayloadRecord(
            manifest_version=RAW_MANIFEST_VERSION,
            source="sofascore",
            source_tournament_id=target.source_tournament_id,
            source_season_id=target.source_season_id,
            target_type=target.target_type,
            target_id=target.target_id,
            endpoint=target.endpoint,
            freshness_key=target.freshness_key,
            request_url=_required(request_url, "request_url"),
            http_status=int(http_status),
            response_headers=headers,
            content_type=headers.get("content-type"),
            content_hash=content_hash,
            hash_algorithm="sha256",
            blob_key=blob_key,
            compression="gzip",
            fetched_at=fetched_at or utc_now_iso(),
            fetcher_version=fetcher_version,
            decoded_bytes=len(body),
            encoded_bytes=len(encoded),
        )
        self._write_json_atomic(self.target_pointer_key(target), asdict(record))
        return record

    def load_record(self, record: RawPayloadRecord) -> bytes:
        if (
            not isinstance(record.content_hash, str)
            or _SHA256_HEX_RE.fullmatch(record.content_hash) is None
            or record.blob_key != self.blob_key(record.content_hash)
        ):
            raise RawPayloadCorrupt(
                f"Invalid raw blob reference: {record.blob_key!r}"
            )
        if (
            isinstance(record.decoded_bytes, bool)
            or not isinstance(record.decoded_bytes, int)
            or record.decoded_bytes < 0
            or record.decoded_bytes > MAX_RAW_DECODED_BYTES
        ):
            raise RawPayloadCorrupt(
                f"Invalid decoded_bytes in raw manifest: {record.decoded_bytes!r}"
            )
        cached = self._get_cached_blob(record.blob_key)
        if cached is not None:
            if (
                len(cached) != record.decoded_bytes
                or hashlib.sha256(cached).hexdigest() != record.content_hash
            ):
                self._evict_key(record.blob_key)
                raise RawPayloadCorrupt(
                    f"Cached content mismatch: expected={record.content_hash}"
                )
            return cached
        compressed = self._read_bytes(record.blob_key)
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(compressed), mode="rb") as gz:
                body = gz.read(MAX_RAW_DECODED_BYTES + 1)
        except (gzip.BadGzipFile, EOFError, OSError, zlib.error) as exc:
            raise RawPayloadCorrupt(f"Invalid gzip blob: {record.blob_key}") from exc
        if len(body) > MAX_RAW_DECODED_BYTES:
            raise RawPayloadCorrupt(
                f"Decompressed blob exceeds maximum size ({MAX_RAW_DECODED_BYTES}B): "
                f"{record.blob_key}"
            )
        actual_hash = hashlib.sha256(body).hexdigest()
        if actual_hash != record.content_hash or len(body) != record.decoded_bytes:
            raise RawPayloadCorrupt(
                f"Content mismatch: expected={record.content_hash}, actual={actual_hash}"
            )
        self._put_cached_blob(record.blob_key, body)
        return body

    def load_blob_bytes(
        self,
        blob_key: str,
        *,
        expected_hash: Optional[str] = None,
    ) -> bytes:
        """Read and verify an immutable content-addressed gzip blob directly."""
        if not isinstance(blob_key, str) or not blob_key.startswith("blobs/sha256/"):
            raise RawPayloadCorrupt(f"Invalid raw blob key: {blob_key!r}")
        parts = blob_key.split("/")
        if (
            len(parts) != 4
            or parts[0] != "blobs"
            or parts[1] != "sha256"
            or not parts[3].endswith(".json.gz")
        ):
            raise RawPayloadCorrupt(f"Invalid raw blob key: {blob_key!r}")
        key_hash = parts[3][: -len(".json.gz")]
        if (
            _SHA256_HEX_RE.fullmatch(key_hash) is None
            or parts[2] != key_hash[:2]
            or blob_key != self.blob_key(key_hash)
        ):
            raise RawPayloadCorrupt(f"Invalid raw blob key: {blob_key!r}")
        if expected_hash is not None:
            if (
                not isinstance(expected_hash, str)
                or _SHA256_HEX_RE.fullmatch(expected_hash) is None
                or expected_hash != key_hash
            ):
                raise RawPayloadCorrupt(
                    f"Blob key/hash mismatch: key={blob_key!r}, expected_hash={expected_hash!r}"
                )
        cached = self._get_cached_blob(blob_key)
        if cached is not None:
            return cached
        compressed = self._read_bytes(blob_key)
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(compressed), mode="rb") as gz:
                body = gz.read(MAX_RAW_DECODED_BYTES + 1)
        except (gzip.BadGzipFile, EOFError, OSError, zlib.error) as exc:
            raise RawPayloadCorrupt(f"Invalid gzip blob: {blob_key}") from exc
        if len(body) > MAX_RAW_DECODED_BYTES:
            raise RawPayloadCorrupt(
                f"Decompressed blob exceeds maximum size ({MAX_RAW_DECODED_BYTES}B): "
                f"{blob_key}"
            )
        actual_hash = hashlib.sha256(body).hexdigest()
        if actual_hash != key_hash:
            raise RawPayloadCorrupt(
                f"Content mismatch: expected={key_hash}, actual={actual_hash}"
            )
        self._put_cached_blob(blob_key, body)
        return body

    def load_blob_json(
        self,
        blob_key: str,
        *,
        expected_hash: Optional[str] = None,
    ) -> object:
        body = self.load_blob_bytes(blob_key, expected_hash=expected_hash)
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RawPayloadSchemaError(
                f"Blob {blob_key} is not valid UTF-8 JSON"
            ) from exc

    def load_bytes(self, target: PayloadTarget) -> tuple[bytes, RawPayloadRecord]:
        key = self.target_pointer_key(target)
        record = self._get_cached_pointer(key)
        if record is None:
            payload = self._read_json(key)
            try:
                record = RawPayloadRecord(**payload)
            except TypeError as exc:
                raise RawPayloadCorrupt(f"Invalid raw payload manifest: {key}") from exc
            if record.manifest_version != RAW_MANIFEST_VERSION or record.target != target:
                raise RawPayloadCorrupt(f"Target/version mismatch in raw manifest: {key}")
            self._put_cached_pointer(key, record)
        return self.load_record(record), record

    def load_json(self, target: PayloadTarget) -> tuple[object, RawPayloadRecord]:
        body, record = self.load_bytes(target)
        try:
            return json.loads(body.decode("utf-8")), record
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RawPayloadSchemaError(
                f"Response {record.content_hash} is not valid UTF-8 JSON"
            ) from exc
