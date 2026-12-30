"""Content-addressed raw response store for SoFIFA v2 keyed by (url, roster_id)."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from typing import Mapping
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from scrapers.base.atomic_state import atomic_write_bytes, atomic_write_json
from scrapers.base.raw_pipeline import FetchedResponse, PlanItem, RawRecord, ReplayEntry
from scrapers.base.safe_raw import (
    safe_gzip_decompress,
    safe_join_under,
    validate_path_segment,
)

_CHALLENGE_MARKERS = (
    "just a moment",
    "_cf_chl_opt",
    "attention required",
    "cf-browser-verification",
    "challenge-platform",
    "sorry, you have been blocked",
)

_CHROMIUM_ERROR_MARKERS = (
    "chrome-error://",
    'id="neterror"',
    "ERR_NO_SUPPORTED_PROXIES",
    "ERR_PROXY_CONNECTION_FAILED",
    "ERR_TUNNEL_CONNECTION_FAILED",
    "ERR_NAME_NOT_RESOLVED",
    "ERR_CONNECTION_REFUSED",
    "ERR_CONNECTION_RESET",
    "ERR_CONNECTION_TIMED_OUT",
    "ERR_EMPTY_RESPONSE",
)


def canonicalize_sofifa_url(url: str) -> str:
    """Normalize a SoFIFA URL so identical logical pages produce the same raw key."""
    parts = urlsplit(url.strip())
    scheme = (parts.scheme or "https").lower()
    netloc = parts.netloc.lower()
    path = parts.path or "/"
    query_pairs = sorted(parse_qsl(parts.query, keep_blank_values=True))
    query = urlencode(query_pairs, doseq=True)
    return urlunsplit((scheme, netloc, path, query, ""))


def _url_roster_key_hash(canonical_url: str, roster_id: str) -> str:
    material = json.dumps(
        {"canonical_url": canonical_url, "roster_id": roster_id},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def detect_error_payload(
    status_code: int,
    body: bytes,
    headers: Mapping[str, str] | None = None,
) -> str | None:
    """Return a short reason string if a response must not be stored as valid raw data."""
    if not body or not body.strip():
        return "empty_body"
    hdrs = {str(k).lower(): str(v).lower() for k, v in (headers or {}).items()}
    if hdrs.get("cf-mitigated"):
        return f"cf_mitigated:{hdrs['cf-mitigated']}"
    if status_code in (403, 429, 503):
        return f"blocked_http_{status_code}"
    if status_code != 200:
        return f"unexpected_http_{status_code}"
    head = body[:16384].decode("utf-8", "replace")
    lower = head.lower()
    for marker in _CHALLENGE_MARKERS:
        if marker in lower:
            return f"challenge_marker:{marker}"
    for marker in _CHROMIUM_ERROR_MARKERS:
        if marker in head:
            return f"chromium_error:{marker}"
    return None


def validate_sofifa_payload(
    url: str,
    status_code: int,
    body: bytes,
    headers: Mapping[str, str] | None = None,
) -> None:
    """Fail closed before saving poisoned responses into raw store or index."""
    reason = detect_error_payload(status_code, body, headers)
    if reason is not None:
        raise ValueError(f"Refusing to persist invalid SoFIFA payload for {url}: {reason}")


class SoFIFARawStore:
    """Immutable local gzip + JSON manifest store implementing RawStoreProtocol.

    Every valid response is stored verbatim under ``blobs/<sha256>.gz`` and
    indexed by ``(canonical_url, roster_id)`` so replay rebuilds all typed
    tables purely from stored raw bytes without network access.
    """

    def __init__(
        self,
        root: str | Path,
        *,
        max_gzip_bytes: int = 64 * 1024 * 1024,
    ) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.max_gzip_bytes = max_gzip_bytes

    def _safe_roster_id(self, roster_id: str | None) -> str:
        raw = str(roster_id or "bootstrap").strip()
        return validate_path_segment(raw, name="roster_id")

    def save(
        self,
        item: PlanItem,
        response: FetchedResponse,
        *,
        attempt: int = 0,
    ) -> RawRecord:
        validate_sofifa_payload(
            response.url,
            response.status_code,
            response.body,
            response.headers,
        )
        roster_id = self._safe_roster_id(item.scope.get("roster_id"))
        canonical_url = canonicalize_sofifa_url(response.url)
        url_key_hash = _url_roster_key_hash(canonical_url, roster_id)
        body_hash = hashlib.sha256(response.body).hexdigest()

        material = json.dumps(
            {
                "item_id": item.item_id,
                "endpoint": item.endpoint,
                "canonical_url": canonical_url,
                "roster_id": roster_id,
                "status_code": response.status_code,
                "body_sha256": body_hash,
                "fetched_at": response.fetched_at,
                "attempt": attempt,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        capture_id = hashlib.sha256(material).hexdigest()

        blob_path = safe_join_under(self.root, "blobs", f"{body_hash}.gz")
        manifest_path = safe_join_under(self.root, "manifests", f"{capture_id}.json")
        index_path = safe_join_under(self.root, "index", roster_id, f"{url_key_hash}.json")

        if not blob_path.exists():
            compressed = gzip.compress(response.body, compresslevel=6, mtime=0)
            atomic_write_bytes(blob_path, compressed, fsync_dir=True)

        manifest_payload = {
            "capture_id": capture_id,
            "item_id": item.item_id,
            "endpoint": item.endpoint,
            "roster_id": roster_id,
            "url": response.url,
            "canonical_url": canonical_url,
            "url_roster_key_sha256": url_key_hash,
            "status_code": response.status_code,
            "body_sha256": body_hash,
            "fetched_at": response.fetched_at,
            "blob_rel": f"blobs/{body_hash}.gz",
            "headers": dict(response.headers),
            "content_type": response.content_type,
            "scope": dict(item.scope),
            "metadata": dict(item.metadata),
        }
        if not manifest_path.exists():
            atomic_write_json(manifest_path, manifest_payload, fsync_dir=True)

        index_payload = {
            "capture_id": capture_id,
            "item_id": item.item_id,
            "endpoint": item.endpoint,
            "roster_id": roster_id,
            "url": response.url,
            "canonical_url": canonical_url,
            "body_sha256": body_hash,
            "fetched_at": response.fetched_at,
        }
        atomic_write_json(index_path, index_payload, fsync_dir=True)

        return RawRecord(
            capture_id=capture_id,
            endpoint=item.endpoint,
            url=response.url,
            status_code=response.status_code,
            body_sha256=body_hash,
            fetched_at=response.fetched_at,
            raw_uri=blob_path.as_uri(),
            body=response.body,
        )

    def load(
        self,
        capture_id: str,
        *,
        expected_url: str | None = None,
    ) -> RawRecord:
        safe_id = validate_path_segment(capture_id, name="capture_id")
        manifest_path = safe_join_under(self.root, "manifests", f"{safe_id}.json")
        if not manifest_path.exists():
            raise FileNotFoundError(f"SoFIFA raw manifest not found: {safe_id}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if expected_url is not None:
            if canonicalize_sofifa_url(manifest["url"]) != canonicalize_sofifa_url(expected_url):
                raise ValueError(
                    f"Raw capture {safe_id} URL mismatch: expected {expected_url}, got {manifest['url']}"
                )
        body_hash = validate_path_segment(manifest["body_sha256"], name="body_sha256")
        blob_path = safe_join_under(self.root, "blobs", f"{body_hash}.gz")
        if not blob_path.exists():
            raise FileNotFoundError(f"SoFIFA raw blob not found: {body_hash}")
        body = safe_gzip_decompress(blob_path.read_bytes(), max_bytes=self.max_gzip_bytes)
        return RawRecord(
            capture_id=manifest["capture_id"],
            endpoint=manifest["endpoint"],
            url=manifest["url"],
            status_code=int(manifest["status_code"]),
            body_sha256=manifest["body_sha256"],
            fetched_at=manifest["fetched_at"],
            raw_uri=blob_path.as_uri(),
            body=body,
        )

    def has_url_and_roster(self, url: str, roster_id: str) -> bool:
        safe_roster = self._safe_roster_id(roster_id)
        canonical_url = canonicalize_sofifa_url(url)
        url_key_hash = _url_roster_key_hash(canonical_url, safe_roster)
        index_path = safe_join_under(self.root, "index", safe_roster, f"{url_key_hash}.json")
        return index_path.exists()

    def load_by_url_and_roster(self, url: str, roster_id: str) -> RawRecord:
        safe_roster = self._safe_roster_id(roster_id)
        canonical_url = canonicalize_sofifa_url(url)
        url_key_hash = _url_roster_key_hash(canonical_url, safe_roster)
        index_path = safe_join_under(self.root, "index", safe_roster, f"{url_key_hash}.json")
        if not index_path.exists():
            raise FileNotFoundError(
                f"No raw capture indexed for url={canonical_url!r}, roster_id={safe_roster!r}"
            )
        pointer = json.loads(index_path.read_text(encoding="utf-8"))
        return self.load(pointer["capture_id"], expected_url=canonical_url)

    def list_replay_entries(
        self,
        *,
        roster_id: str | None = None,
        endpoint: str | None = None,
        include_bootstrap: bool = False,
    ) -> tuple[ReplayEntry, ...]:
        manifests_dir = self.root / "manifests"
        if not manifests_dir.exists():
            return ()
        filter_roster = self._safe_roster_id(roster_id) if roster_id is not None else None
        grouped: dict[tuple[str, str], tuple[PlanItem, list[tuple[str, str]]]] = {}
        for path in sorted(manifests_dir.glob("*.json")):
            manifest = json.loads(path.read_text(encoding="utf-8"))
            rec_roster = str(manifest.get("roster_id") or "")
            rec_endpoint = str(manifest.get("endpoint") or "")
            if filter_roster is not None:
                is_bootstrap = include_bootstrap and rec_roster == "bootstrap" and rec_endpoint == "rosters"
                if rec_roster != filter_roster and not is_bootstrap:
                    continue
            if endpoint is not None and rec_endpoint != endpoint:
                continue
            item_id = str(manifest.get("item_id") or manifest["capture_id"])
            key = (rec_roster, item_id)
            if key not in grouped:
                scope = dict(manifest.get("scope") or {})
                scope.setdefault("roster_id", rec_roster)
                item = PlanItem(
                    item_id=item_id,
                    endpoint=rec_endpoint,
                    url=str(manifest["url"]),
                    scope=scope,
                    metadata=dict(manifest.get("metadata") or {}),
                )
                grouped[key] = (item, [])
            grouped[key][1].append((str(manifest.get("fetched_at") or ""), str(manifest["capture_id"])))

        entries: list[ReplayEntry] = []
        for _key in sorted(grouped):
            item, pairs = grouped[_key]
            capture_ids = tuple(cid for _ts, cid in sorted(pairs))
            entries.append(ReplayEntry(item=item, capture_ids=capture_ids))
        return tuple(entries)
