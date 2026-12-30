"""Zero-transport offline replay from persisted WhoScored raw S3 blobs.

Never imports or instantiates ``WhoScoredTransport``, proxy managers, or
FlareSolverr. Reads gzipped raw pages in parallel, parses them across worker
processes, and commits matches in large batches.
"""

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Optional, Sequence

from .domain import WhoScoredScope
from .parsers import (
    DatasetStatus,
    MatchCentreDataAbsent,
    PARSER_VERSION,
    WhoScoredParseError,
    is_valid_match_page_without_matchcentre,
    parse_match_html,
)
from .raw_store import RawObjectNotFound, RawStoreError, match_page_target
from .repository import (
    MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX,
    ManifestFailure,
    MatchCommit,
    WhoScoredTruncatedMatchError,
    deterministic_match_not_available_batch_id,
    entity_id_payload_sha256,
    event_type_dictionary_sha256,
)

import logging
import os
import re

logger = logging.getLogger(__name__)


@dataclass
class OfflineReplayResult:
    """Lightweight ``EntityResult``-compatible outcome without importing service/transport."""

    entity: str
    scope: str
    attempted: int = 0
    succeeded: int = 0
    skipped: int = 0
    retryable: list[str] = field(default_factory=list)
    terminal: list[str] = field(default_factory=list)
    tables: list[str] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    committed_batches: dict[str, list[str]] = field(default_factory=dict)
    attempted_snapshots: dict[str, dict[str, Any]] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    traffic: dict[str, Any] = field(default_factory=dict)

    @property
    def status(self) -> str:
        if self.errors:
            return "failed"
        if self.retryable:
            return "retryable"
        return "success"

    def as_dict(self) -> dict[str, Any]:
        return {
            "entity": self.entity,
            "scope": self.scope,
            "status": self.status,
            "attempted": self.attempted,
            "succeeded": self.succeeded,
            "skipped": self.skipped,
            "retryable": list(self.retryable),
            "terminal": list(self.terminal),
            "tables": list(dict.fromkeys(self.tables)),
            "counts": dict(self.counts),
            "committed_batches": {
                str(kind): list(batch_ids)
                for kind, batch_ids in self.committed_batches.items()
            },
            "attempted_snapshots": {
                str(kind): dict(snapshot)
                for kind, snapshot in self.attempted_snapshots.items()
            },
            "metadata": dict(self.metadata),
            "errors": list(self.errors),
            "traffic": dict(self.traffic),
        }

DEFAULT_OFFLINE_REPLAY_BATCH_SIZE = 500
MAX_OFFLINE_REPLAY_BATCH_SIZE = 1000
DEFAULT_OFFLINE_IO_WORKERS = 16
MAX_OFFLINE_IO_WORKERS = 32
DEFAULT_OFFLINE_PARSE_WORKERS = 4
MAX_OFFLINE_PARSE_WORKERS = 16
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_PARALLEL_PARSE_MIN_ITEMS = 8

_MATCH_TABLES = (
    "iceberg.bronze.whoscored_matches",
    "iceberg.bronze.whoscored_events",
    "iceberg.bronze.whoscored_lineups",
    "iceberg.bronze.whoscored_substitutions",
    "iceberg.bronze.whoscored_formations",
    "iceberg.bronze.whoscored_team_match_stats",
    "iceberg.bronze.whoscored_player_match_stats",
    "iceberg.bronze.whoscored_event_type_dictionary",
    "iceberg.bronze.whoscored_match_ingest_manifest",
)


def _parse_offline_match_worker(
    item: tuple[int, str, WhoScoredScope, Optional[str]],
) -> tuple[int, Any, Optional[str], bool, bool]:
    """Top-level picklable worker: parse one match HTML string."""
    game_id, html, scope, game = item
    try:
        parsed = parse_match_html(html, scope=scope, game_id=game_id, game=game)
        return (game_id, parsed, None, False, False)
    except MatchCentreDataAbsent as exc:
        valid_no_mc = is_valid_match_page_without_matchcentre(html, game_id=game_id)
        return (game_id, None, str(exc), valid_no_mc, False)
    except WhoScoredTruncatedMatchError as exc:
        return (game_id, None, str(exc), False, True)
    except WhoScoredParseError as exc:
        return (game_id, None, str(exc), False, False)


def _load_one_raw_page(
    raw_store: Any,
    candidate: Any,
) -> tuple[Any, Optional[tuple[str, str, str, int]], Optional[str]]:
    sha = getattr(candidate, "payload_sha256", None)
    try:
        if isinstance(sha, str) and _SHA256_RE.fullmatch(sha):
            try:
                html, raw_uri, wire_bytes = raw_store.load_blob_by_hash(sha)
                return candidate, (html, raw_uri, sha, int(wire_bytes)), None
            except RawObjectNotFound:
                pass
        raw, record = raw_store.load_bytes(match_page_target(int(candidate.game_id)))
        charset = record.charset or "utf-8"
        html = raw.decode(charset)
        return (
            candidate,
            (
                html,
                raw_store.object_uri(record.blob_key),
                record.content_hash,
                int(record.encoded_bytes),
            ),
            None,
        )
    except (RawStoreError, UnicodeDecodeError) as exc:
        return (
            candidate,
            None,
            f"game {candidate.game_id} raw load: {type(exc).__name__}: {exc}",
        )


def _run_parse_batch(
    loaded: Sequence[tuple[Any, tuple[str, str, str, int]]],
    scope: WhoScoredScope,
    parse_workers: int,
) -> list[tuple[int, Any, Optional[str], bool, bool]]:
    payloads = [
        (int(cand.game_id), raw_info[0], scope, cand.game)
        for cand, raw_info in loaded
    ]
    if parse_workers > 1 and len(payloads) >= _PARALLEL_PARSE_MIN_ITEMS:
        try:
            with ProcessPoolExecutor(max_workers=parse_workers) as pool:
                return list(pool.map(_parse_offline_match_worker, payloads))
        except (OSError, PermissionError, NotImplementedError) as exc:
            logger.warning(
                "Offline replay process pool unavailable (%s); falling back to in-process parsing",
                exc,
            )
    return [_parse_offline_match_worker(item) for item in payloads]


def _record_chunk_dictionaries(
    repository: Any,
    pending: Sequence[tuple[MatchCommit, Any]],
    result: OfflineReplayResult,
) -> None:
    seen_digests: set[str] = set()
    for commit, parsed in pending:
        event_types = getattr(parsed, "event_types", None)
        if not event_types:
            continue
        digest = event_type_dictionary_sha256(event_types)
        if digest in seen_digests:
            continue
        seen_digests.add(digest)
        try:
            if repository.record_event_type_dictionary(
                event_types,
                game_id=commit.game_id,
                parser_version=commit.parser_version,
            ):
                result.counts["event_type_dictionary"] = result.counts.get(
                    "event_type_dictionary", 0
                ) + len(event_types)
        except Exception as exc:
            result.errors.append(
                f"event type dictionary (game {commit.game_id}): "
                f"{type(exc).__name__}: {exc}"
            )
            return


def replay_scope_offline(
    *,
    scope: WhoScoredScope,
    repository: Any,
    raw_store: Any,
    match_ids: Optional[Sequence[int]] = None,
    limit: Optional[int] = None,
    only_outdated_parser: bool = False,
    batch_size: int = DEFAULT_OFFLINE_REPLAY_BATCH_SIZE,
    io_workers: int = DEFAULT_OFFLINE_IO_WORKERS,
    parse_workers: int = DEFAULT_OFFLINE_PARSE_WORKERS,
    ensure_schema: bool = True,
) -> OfflineReplayResult:
    """Replay persisted match HTML blobs for one scope without any network/proxy."""
    if not 1 <= int(batch_size) <= MAX_OFFLINE_REPLAY_BATCH_SIZE:
        raise ValueError(
            f"batch_size must be in 1..{MAX_OFFLINE_REPLAY_BATCH_SIZE}"
        )
    if not 1 <= int(io_workers) <= MAX_OFFLINE_IO_WORKERS:
        raise ValueError(f"io_workers must be in 1..{MAX_OFFLINE_IO_WORKERS}")
    if not 1 <= int(parse_workers) <= MAX_OFFLINE_PARSE_WORKERS:
        raise ValueError(f"parse_workers must be in 1..{MAX_OFFLINE_PARSE_WORKERS}")

    if ensure_schema and os.environ.get("WHOSCORED_SCHEMA_READY") != "1":
        repository.ensure_schema()

    candidates = repository.list_offline_replay_candidates(
        scope.competition_id,
        scope.season_id,
        match_ids=match_ids,
        only_outdated_parser=only_outdated_parser,
        limit=limit,
    )
    result = OfflineReplayResult(
        "matches",
        scope.spec,
        committed_batches={"match": [], "match_not_available": []},
    )
    result.attempted = len(candidates)
    result.attempted_snapshots["match"] = {
        "schema_version": 1,
        "count": result.attempted,
        "payload_sha256": entity_id_payload_sha256(
            int(cand.game_id) for cand in candidates
        ),
    }
    result.metadata["offline_replay"] = {
        "batch_size": int(batch_size),
        "io_workers": int(io_workers),
        "parse_workers": int(parse_workers),
        "only_outdated_parser": bool(only_outdated_parser),
    }

    for offset in range(0, len(candidates), int(batch_size)):
        chunk = candidates[offset : offset + int(batch_size)]
        if int(io_workers) > 1 and len(chunk) > 1:
            with ThreadPoolExecutor(max_workers=int(io_workers)) as io_pool:
                io_results = list(
                    io_pool.map(lambda c: _load_one_raw_page(raw_store, c), chunk)
                )
        else:
            io_results = [_load_one_raw_page(raw_store, c) for c in chunk]

        loaded: list[tuple[Any, tuple[str, str, str, int]]] = []
        for cand, raw_info, io_err in io_results:
            if io_err is not None or raw_info is None:
                result.errors.append(io_err or f"game {cand.game_id} raw load failed")
                continue
            loaded.append((cand, raw_info))
        if not loaded:
            continue

        parsed_results = _run_parse_batch(loaded, scope, int(parse_workers))
        chunk_pending: list[tuple[MatchCommit, Any]] = []
        failure_rows: list[dict[str, Any]] = []
        failure_outcomes: list[tuple[str, str]] = []

        for (cand, raw_info), (gid, parsed, err_msg, valid_no_mc, is_truncated) in zip(
            loaded, parsed_results
        ):
            _html, raw_uri, actual_sha256, wire_bytes = raw_info
            if parsed is None:
                if valid_no_mc:
                    try:
                        frow, fbid = repository.build_failure_row(
                            ManifestFailure(
                                game_id=int(gid),
                                league=scope.competition_id,
                                season=scope.season_id,
                                state="not_available",
                                failure_code="source_not_available",
                                error=str(err_msg or "matchCentreData absent")[:4000],
                                retry_after=None,
                                attempt_no=max(1, int(cand.attempt_no or 1)),
                                game=cand.game,
                                kickoff=cand.kickoff,
                                is_opta=cand.match_is_opta,
                                transport_mode=cand.transport_mode or "offline_replay",
                                proxy_mode="none",
                                http_status=int(cand.http_status or 200),
                                payload_sha256=actual_sha256,
                                raw_uri=raw_uri,
                            )
                        )
                        expected_fbid = deterministic_match_not_available_batch_id(
                            int(gid),
                            league=scope.competition_id,
                            season=scope.season_id,
                            failure_code="source_not_available",
                            http_status=int(cand.http_status or 200),
                            payload_sha256=actual_sha256,
                            raw_uri=raw_uri,
                        )
                        if (
                            not isinstance(fbid, str)
                            or not fbid.startswith(MATCH_NOT_AVAILABLE_BATCH_ID_PREFIX)
                            or fbid != expected_fbid
                        ):
                            result.errors.append(
                                f"game {gid}: invalid offline not_available batch id"
                            )
                        else:
                            failure_rows.append(frow)
                            failure_outcomes.append(("not_available", fbid))
                    except Exception as exc:
                        result.errors.append(
                            f"game {gid} offline not_available manifest: "
                            f"{type(exc).__name__}: {exc}"
                        )
                else:
                    label = "truncated" if is_truncated else "parse"
                    result.errors.append(f"game {gid} offline {label}: {err_msg}")
                continue

            additional = {
                name: dataset.rows
                for name, dataset in parsed.datasets.items()
                if name not in {"events", "lineups"}
            }
            commit = MatchCommit(
                game_id=int(gid),
                league=scope.competition_id,
                season=scope.season_id,
                game=cand.game,
                payload_sha256=actual_sha256,
                raw_uri=raw_uri,
                events=parsed.events.rows,
                lineups=parsed.lineups.rows,
                lineups_available=(parsed.lineups.status is DatasetStatus.AVAILABLE),
                transport_mode=cand.transport_mode or "offline_replay",
                proxy_mode="none",
                http_status=int(cand.http_status or 200),
                direct_bytes=int(cand.direct_bytes or wire_bytes),
                parser_version=parsed.parser_version or PARSER_VERSION,
                kickoff=cand.kickoff,
                attempt_no=max(1, int(cand.attempt_no or 1)),
                datasets=additional,
                dataset_statuses={
                    name: dataset.status.value
                    for name, dataset in parsed.datasets.items()
                },
                is_opta=cand.match_is_opta,
                schedule_status=cand.schedule_status,
            )
            try:
                repository.validate_match_commit(commit)
            except (WhoScoredTruncatedMatchError, ValueError) as exc:
                result.errors.append(f"game {gid} offline validate: {exc}")
                continue
            chunk_pending.append((commit, parsed))

        if chunk_pending:
            try:
                expected_batch_ids = tuple(c.batch_id for c, _p in chunk_pending)
                committed_batch_ids = tuple(
                    repository.commit_matches([c for c, _p in chunk_pending])
                )
                if committed_batch_ids != expected_batch_ids:
                    raise RuntimeError(
                        "match repository returned different committed batch ids"
                    )
            except Exception as exc:
                result.errors.append(f"offline match batch: {type(exc).__name__}: {exc}")
            else:
                result.committed_batches["match"].extend(committed_batch_ids)
                result.succeeded += len(chunk_pending)
                for _commit, parsed in chunk_pending:
                    for name, dataset in parsed.datasets.items():
                        result.counts[name] = (
                            result.counts.get(name, 0) + dataset.row_count
                        )
                _record_chunk_dictionaries(repository, chunk_pending, result)

        if failure_rows:
            try:
                repository.write_failure_rows(failure_rows)
            except Exception as exc:
                result.errors.append(
                    f"offline match failure manifests ({len(failure_rows)} rows): "
                    f"{type(exc).__name__}: {exc}"
                )
            else:
                for _state, fbid in failure_outcomes:
                    result.committed_batches["match_not_available"].append(fbid)
                    result.succeeded += 1
                    result.counts["not_available"] = (
                        result.counts.get("not_available", 0) + 1
                    )

    if candidates or result.succeeded:
        result.tables.extend(_MATCH_TABLES)
    return result
