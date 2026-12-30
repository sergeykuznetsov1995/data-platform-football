#!/usr/bin/env python3
"""Production orchestration for manifest-backed WhoScored ingestion.

The public commands are deliberately workflow-shaped:

``discover``
    Refresh and atomically publish the complete source-owned catalog.
``daily``
    Read active scopes from that persisted catalog and incrementally ingest
    them.  There is no fallback to the historical six-league allow-list.
``history``
    Run one journal-led scope chunk without immutable plans or receipts.
``backfill``
    Freeze an immutable S3 plan, append one receipt per 25-match/200-profile
    work item, and resume from those receipts after a task/process failure.
``replay``
    Re-parse explicitly selected match raw objects through the normal
    raw-cache-first service path.

Only these workflow commands are public.  Entity-level compatibility commands
were removed after the resumable backfill/replay paths superseded them.
"""

from __future__ import annotations

import argparse
import contextvars
import datetime as datetime_lib
import hashlib
import json
import logging
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, MutableMapping, Optional, Sequence


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


REPORT_SCHEMA_VERSION = 3
# Exit code of a run stopped by a dead residential pool (#1476): distinct from
# 1 (failed) and 2 (retryable); the report is written, validate_data is red.
SOURCE_UNAVAILABLE_EXIT_CODE = 3
# Per-scope cap of the daily match run: a duration guard only (#1474).  The
# largest denominator backlog on 26.09.2026 was 264 (MLS 2026), 1 350 in all.
DAILY_MATCH_LIMIT_PER_SCOPE = 300
DAILY_MATCH_RETRY_MAX_SCOPES = 5
DAILY_MATCH_RETRY_MAX_IDS = 10
# Weekly work (catalog discovery, stage feeds) runs only in the Monday morning
# run of the twice-daily DAG (10:00 and 22:00 UTC, #1474).  The gate judges the
# run slot the DAG passes (data_interval_end), not the wall clock: ingest_stages
# starts only after ingest_matches, hours after the slot.
WEEKLY_GATE_WEEKDAY = 0
WEEKLY_GATE_BEFORE_HOUR_UTC = 12
DAILY_PARTS = ("matches", "stages", "profiles")
PUBLIC_COMMANDS = ("discover", "daily", "history", "backfill", "replay")
COMMANDS = PUBLIC_COMMANDS
DEFAULT_BACKFILL_CHUNK_SIZE = 25
_SAFE_QUEUE_ID = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")
_PLAN_ID = re.compile(r"^[0-9a-f]{64}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_PRODUCER_COMMIT_PATTERNS = {
    "scope": re.compile(r"^wss2-[0-9a-f]{64}$"),
    "match": re.compile(r"^ws2-v3-[0-9a-f]{64}$"),
    "match_not_available": re.compile(r"^wsna2-v3-[0-9a-f]{64}$"),
    "preview": re.compile(r"^wsp2-v3-[0-9a-f]{64}$"),
    "preview_not_available": re.compile(r"^wspna2-v3-[0-9a-f]{64}$"),
    "profile": re.compile(r"^wspr2-v3-[0-9a-f]{64}$"),
    "profile_not_available": re.compile(r"^wsprna2-[0-9a-f]{64}$"),
}
_PRODUCER_ATTEMPT_KINDS = ("match", "preview", "profile")
TRANSPORT_POLICIES = ("direct_only",)
_RUNNER_FORBIDDEN_AUTHORITY_ENV_NAMES = (
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "PROXY_FILTER_CONTROL_TOKEN",
    "PROXY_FILTER_URL",
    "SOFASCORE_PROXY_CONTROL_TOKEN",
    "SOFASCORE_PROXY_CONTROL_URL",
    "TM_PROXY_CONTROL_TOKEN",
    "TM_PROXY_CONTROL_URL",
    "WHOSCORED_PAID_PROXY_URL",
    "WHOSCORED_PROXY_CONTROL_URL",
    "WHOSCORED_PROXY_CONTROL_TOKEN",
    "WHOSCORED_PROXY_CAMPAIGN_LEDGER_PATH",
    "PROXY_FILTER_LEDGER_PATH",
    "WHOSCORED_PROXY_APPROVAL_HMAC_SECRET",
    "WHOSCORED_PROXY_LEDGER_HMAC_SECRET",
    "WHOSCORED_PAID_ALERT_HMAC_SECRET",
    "WHOSCORED_PAID_ALERT_SECRET_PATH",
    "WHOSCORED_PAID_ALERT_BINDING_PATH",
    "WHOSCORED_PAID_ALERT_RECEIPT_ROOT",
    "WHOSCORED_PAID_GATEWAY_TOKEN",
)
_CANONICAL_SEASON_RE = re.compile(
    r"^[0-9]{4}(?:-(?:single|split|multi)-ws[1-9][0-9]*)?$"
)
TABLE_NAME_BY_ENTITY = {
    "competitions": "whoscored_competitions",
    "seasons": "whoscored_seasons",
    "stages": "whoscored_stages",
    "schedule": "whoscored_schedule",
    "missing_players": "whoscored_missing_players",
    "events": "whoscored_events",
    "lineups": "whoscored_lineups",
    "player_profile": "whoscored_player_profile_versions",
}


class RetryableWork(RuntimeError):
    """The service committed progress but retained retryable entity ids."""

    retryable = True


@dataclass(frozen=True, order=True)
class RunnerScope:
    """Syntax-checked scope used before the runtime catalog is imported."""

    competition_id: str
    season_id: str

    @property
    def spec(self) -> str:
        return f"{self.competition_id}={self.season_id}"

    @classmethod
    def parse(cls, value: str) -> "RunnerScope":
        competition_id, separator, season_id = value.rpartition("=")
        competition_id = competition_id.strip()
        season_id = season_id.strip()
        if not separator or not competition_id or not season_id:
            raise ValueError(
                f"Invalid scope {value!r}; expected COMPETITION=CANONICAL_SEASON"
            )
        if _CANONICAL_SEASON_RE.fullmatch(season_id) is None:
            raise ValueError(
                f"Invalid canonical season in {value!r}; expected four digits "
                "or a strict collision identity such as "
                "2021-single-ws8534"
            )
        return cls(competition_id=competition_id, season_id=season_id)


def _utc_now_iso() -> str:
    return datetime_lib.datetime.now(datetime_lib.timezone.utc).isoformat()


def _parse_run_slot(value: str) -> datetime_lib.datetime:
    try:
        slot = datetime_lib.datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"run slot must be an ISO-8601 datetime, got {value!r}"
        ) from exc
    if slot.tzinfo is None:
        slot = slot.replace(tzinfo=datetime_lib.timezone.utc)
    return slot.astimezone(datetime_lib.timezone.utc)


HISTORY_STATE_PATH = "/opt/airflow/logs/whoscored-history.sqlite3"
HISTORY_MAX_WORKERS = 4
HISTORY_WORKER_TIMEOUT_SECONDS = 2640.0
HISTORY_WORKER_TERM_GRACE_SECONDS = 5.0
_HISTORY_WORKER_SUPERVISION: contextvars.ContextVar[
    Optional[Mapping[int, tuple[str, str]]]
] = contextvars.ContextVar("_HISTORY_WORKER_SUPERVISION", default=None)


def _history_workers(value: str) -> int:
    """Clamp the Airflow Variable to 1..4; anything unreadable means one."""
    try:
        return min(HISTORY_MAX_WORKERS, max(1, int(str(value).strip())))
    except ValueError:
        return 1


def _history_worker(value: str) -> tuple[int, int]:
    index, _, total = str(value).partition("/")
    try:
        worker = int(index), int(total)
    except ValueError:
        worker = (-1, 0)
    if not (1 <= worker[1] <= HISTORY_MAX_WORKERS and 0 <= worker[0] < worker[1]):
        raise argparse.ArgumentTypeError("--worker must be INDEX/COUNT, COUNT in 1..4")
    return worker


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run WhoScored ingestion")
    parser.add_argument("command", choices=COMMANDS)
    parser.add_argument(
        "--scope",
        action="append",
        default=[],
        metavar="COMPETITION=SEASON",
        help=(
            "Explicit persisted catalog scope; repeat for multiple scopes. "
            "daily discovers active scopes when omitted"
        ),
    )
    parser.add_argument(
        "--scopes-json",
        default=None,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--game-id",
        action="append",
        default=[],
        type=int,
        help="Explicit match id for replay/backfill; repeat as needed",
    )
    parser.add_argument("--game-ids-json", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--date-from", default=None, metavar="YYYY-MM-DD")
    parser.add_argument("--date-to", default=None, metavar="YYYY-MM-DD")
    parser.add_argument(
        "--as-of-date",
        default=None,
        metavar="YYYY-MM-DD",
        help="Immutable source-observation date for catalog discovery",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_BACKFILL_CHUNK_SIZE,
        help="Checkpointed match chunk size (backfill default: 25)",
    )
    parser.add_argument("--queue-id", default=None)
    parser.add_argument(
        "--plan-id",
        default=None,
        help="Resume one exact durable backfill plan (requires --queue-id)",
    )
    parser.add_argument(
        "--state-dir",
        default=None,
        help=(
            "Removed local-checkpoint option retained only for an explicit "
            "migration error; configure WHOSCORED_RAW_STORE_URI instead"
        ),
    )
    parser.add_argument("--max-work-items", type=int, default=100)
    parser.add_argument(
        "--all-catalog",
        action="store_true",
        help="Backfill every eligible persisted catalog scope",
    )
    parser.add_argument(
        "--skip-profiles",
        action="store_true",
        help="Daily mapped-task mode; profiles run once in a separate task",
    )
    parser.add_argument(
        "--profiles-only",
        action="store_true",
        help="Daily global profile refresh using every active catalog scope",
    )
    parser.add_argument(
        "--transport-policy",
        choices=TRANSPORT_POLICIES,
        default=None,
        help="Route policy; only direct_only exists (#1487)",
    )
    parser.add_argument(
        "--direct-only",
        dest="direct_only",
        action="store_true",
        default=None,
        help="Compatibility alias for --transport-policy direct_only",
    )
    parser.add_argument(
        "--full-history",
        action="store_true",
        help="Discover every historical stage (discover/backfill only)",
    )
    parser.add_argument(
        "--catalog-batch-id",
        default=None,
        help="Pin a daily worker to one immutable discovered-catalog generation",
    )
    parser.add_argument("--profiles-limit", type=int, default=500)
    parser.add_argument(
        "--expected-profile-candidate-count",
        type=int,
        default=None,
        help="Exact due-profile count frozen by the daily Airflow planner",
    )
    parser.add_argument(
        "--expected-profile-candidate-sha256",
        default=None,
        help="SHA-256 of the exact due-profile player-id set",
    )
    parser.add_argument("--max-matches", type=int, default=None)
    parser.add_argument("--split-lanes", choices=("true", "false"), default="false")
    parser.add_argument("--workers", type=_history_workers, default=1,
                        help="history: parallel worker processes (1..4, clamped)")
    parser.add_argument("--worker", type=_history_worker, default=None,
                        help=argparse.SUPPRESS)
    parser.add_argument(
        "--daily-part",
        choices=DAILY_PARTS,
        default="matches",
        help=(
            "daily only: 'matches' = schedule, matches and previews; "
            "'stages' = weekly stage statistics feeds; "
            "'profiles' = weekly player profile refresh batch"
        ),
    )
    parser.add_argument(
        "--include-profiles",
        action="store_true",
        default=False,
        help="history only: collect up to 25 player profiles inside each match chunk",
    )
    parser.add_argument(
        "--weekly-gate",
        metavar="RUN_SLOT",
        type=_parse_run_slot,
        default=None,
        help=(
            "discover / daily --daily-part stages: ISO-8601 run slot; work "
            "runs only for the Monday morning slot (UTC), otherwise the "
            "runner exits successfully without work"
        ),
    )
    parser.add_argument(
        "--include-frozen",
        action="store_true",
        default=False,
        help=(
            "daily only: re-check closed inactive denominator seasons that "
            "would otherwise be skipped when already verified in Bronze"
        ),
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        default=False,
        help="replay only: reparse persisted raw blobs without transport, proxies, or browser",
    )
    parser.add_argument(
        "--all-scopes",
        action="store_true",
        default=False,
        help="replay --offline only: replay every catalog scope with persisted match manifests",
    )
    parser.add_argument(
        "--only-outdated-parser",
        action="store_true",
        default=False,
        help="replay --offline only: skip matches already succeeded under the current parser version",
    )
    parser.add_argument(
        "--replay-batch-size",
        type=int,
        default=500,
        help="replay --offline only: matches committed per batch (1..1000)",
    )
    parser.add_argument(
        "--replay-io-workers",
        type=int,
        default=16,
        help="replay --offline only: parallel raw-store read threads (1..32)",
    )
    parser.add_argument(
        "--replay-parse-workers",
        type=int,
        default=4,
        help="replay --offline only: parallel HTML parse processes (1..16)",
    )
    parser.add_argument("--output", default="/tmp/whoscored_result.json")
    return parser


def _merge_json_selectors(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    for attribute, raw, converter in (
        ("scope", args.scopes_json, str),
        ("game_id", args.game_ids_json, int),
    ):
        if raw is None:
            continue
        try:
            values = json.loads(raw)
            if not isinstance(values, list):
                raise TypeError("expected a JSON array")
            converted = [converter(value) for value in values]
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            parser.error(f"--{attribute.replace('_', '-')}s-json is invalid: {exc}")
        getattr(args, attribute).extend(converted)


def _resolve_scopes(
    parser: argparse.ArgumentParser, values: Sequence[str]
) -> list[RunnerScope]:
    try:
        scopes = [RunnerScope.parse(raw) for raw in values]
    except ValueError as exc:
        parser.error(str(exc))
    if len({scope.spec for scope in scopes}) != len(scopes):
        parser.error("Duplicate --scope values are not allowed")
    return scopes


def _validate_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> list[RunnerScope]:
    scopes = _resolve_scopes(parser, args.scope)
    args.transport_policy = args.transport_policy or "direct_only"
    args.direct_only = True
    if args.command == "history" and (scopes or args.max_matches is not None):
        parser.error("history uses its computed queue and fixed match limit")
    if (args.workers != 1 or args.worker is not None) and (
            args.command != "history" or args.transport_policy != "direct_only"):
        parser.error("--workers/--worker are valid only for direct_only history")
    if args.chunk_size <= 0:
        parser.error("--chunk-size must be positive")
    if args.command == "backfill" and args.chunk_size != DEFAULT_BACKFILL_CHUNK_SIZE:
        parser.error("--chunk-size is fixed at 25 by the durable plan contract")
    if not 1 <= args.max_work_items <= 100:
        parser.error("--max-work-items must be in 1..100")
    if args.command == "backfill" and args.state_dir is not None:
        parser.error(
            "--state-dir local checkpoints were removed; configure the "
            "WhoScored S3 raw/ops store"
        )
    if args.profiles_limit < 0:
        parser.error("--profiles-limit must be non-negative")
    if args.include_profiles and args.command != "history":
        parser.error("--include-profiles is valid only for history")
    profile_contract_values = (
        args.expected_profile_candidate_count,
        args.expected_profile_candidate_sha256,
    )
    weekly_profiles_mode = args.command == "daily" and args.daily_part == "profiles"
    if weekly_profiles_mode:
        from scrapers.whoscored.profile_policy import (
            daily_profile_candidate_hard_cap,
        )

        try:
            profile_hard_cap = daily_profile_candidate_hard_cap()
        except ValueError as exc:
            parser.error(str(exc))
        if not 1 <= args.profiles_limit <= profile_hard_cap:
            parser.error(
                f"--profiles-limit must be in 1..{profile_hard_cap} for weekly profiles"
            )
    runs_profiles = (
        args.command == "daily"
        and not weekly_profiles_mode
        and not args.skip_profiles
    )
    if runs_profiles:
        from scrapers.whoscored.profile_policy import (
            daily_profile_candidate_hard_cap,
        )

        try:
            profile_hard_cap = daily_profile_candidate_hard_cap()
        except ValueError as exc:
            parser.error(str(exc))
        if any(value is None for value in profile_contract_values):
            parser.error(
                "daily profile work requires both exact profile candidate identity "
                "arguments"
            )
        if not 0 <= args.expected_profile_candidate_count <= profile_hard_cap:
            parser.error(
                "expected profile candidate count must be in 0..configured hard cap"
            )
        if args.profiles_limit != args.expected_profile_candidate_count:
            parser.error(
                "--profiles-limit must cover the exact expected profile backlog"
            )
        if (
            re.fullmatch(r"[0-9a-f]{64}", str(args.expected_profile_candidate_sha256))
            is None
        ):
            parser.error("expected profile candidate SHA-256 must be 64 lowercase hex")
    elif any(value is not None for value in profile_contract_values):
        parser.error(
            "profile candidate identity arguments are valid only for daily profile work"
        )
    if args.max_matches is not None and args.max_matches < 0:
        parser.error("--max-matches must be non-negative")
    if args.queue_id and not _SAFE_QUEUE_ID.fullmatch(args.queue_id):
        parser.error(
            "--queue-id must contain only letters, digits, dot, underscore, "
            "or dash (maximum 120 characters)"
        )
    if args.plan_id:
        if args.command != "backfill" or _PLAN_ID.fullmatch(args.plan_id) is None:
            parser.error("--plan-id must be a 64-hex backfill plan id")
        if not args.queue_id:
            parser.error("--plan-id requires --queue-id")
        if (
            scopes
            or args.game_id
            or args.all_catalog
            or args.full_history
            or args.date_from
            or args.date_to
        ):
            parser.error("--plan-id resume does not accept mutable backfill selectors")
    if (
        args.command == "backfill"
        and not args.plan_id
        and not scopes
        and not args.all_catalog
    ):
        parser.error("backfill requires --scope or --all-catalog")
    if args.command != "backfill" and args.all_catalog:
        parser.error("--all-catalog is valid only for backfill")
    if scopes and args.all_catalog:
        parser.error("--scope and --all-catalog are mutually exclusive")
    if args.command == "backfill" and args.game_id and len(scopes) != 1:
        parser.error("backfill --game-id requires exactly one --scope")
    if args.command == "replay":
        if args.offline:
            if bool(scopes) == bool(args.all_scopes):
                parser.error("replay --offline requires either --scope or --all-scopes")
            if args.all_scopes and args.game_id:
                parser.error("--game-id cannot be combined with --all-scopes")
            if not 1 <= args.replay_batch_size <= 1000:
                parser.error("--replay-batch-size must be in 1..1000")
            if not 1 <= args.replay_io_workers <= 32:
                parser.error("--replay-io-workers must be in 1..32")
            if not 1 <= args.replay_parse_workers <= 16:
                parser.error("--replay-parse-workers must be in 1..16")
        else:
            if (
                args.all_scopes
                or args.only_outdated_parser
                or args.replay_batch_size != 500
                or args.replay_io_workers != 16
                or args.replay_parse_workers != 4
            ):
                parser.error("offline replay flags require --offline")
            if not scopes or not args.game_id:
                parser.error("replay requires both --scope and --game-id")
    elif (
        args.offline
        or args.all_scopes
        or args.only_outdated_parser
        or args.replay_batch_size != 500
        or args.replay_io_workers != 16
        or args.replay_parse_workers != 4
    ):
        parser.error("offline replay flags are valid only for replay")
    if args.command != "daily" and (args.skip_profiles or args.profiles_only):
        parser.error("--skip-profiles/--profiles-only are valid only for daily")
    if args.skip_profiles and args.profiles_only:
        parser.error("--skip-profiles and --profiles-only are mutually exclusive")
    if args.daily_part == "profiles" and (
        args.command != "daily" or args.skip_profiles or args.profiles_only
    ):
        parser.error(
            "--daily-part profiles is valid only for daily without --skip-profiles/--profiles-only"
        )
    if args.daily_part == "stages" and (
        args.command != "daily" or not args.skip_profiles
    ):
        parser.error("--daily-part stages is valid only for daily --skip-profiles")
    if args.weekly_gate is not None and not (
        args.command == "discover"
        or (args.command == "daily" and args.daily_part in {"stages", "profiles"})
    ):
        parser.error(
            "--weekly-gate is valid only for discover or daily --daily-part stages/profiles"
        )
    if args.full_history and args.command not in {"discover", "backfill"}:
        parser.error("--full-history is valid only for discover or backfill")
    if args.catalog_batch_id:
        if args.command != "daily" or not _SAFE_QUEUE_ID.fullmatch(
            str(args.catalog_batch_id)
        ):
            parser.error("--catalog-batch-id is a safe daily-only generation id")
    for attribute in ("date_from", "date_to", "as_of_date"):
        value = getattr(args, attribute)
        if value is None:
            continue
        option = "--" + attribute.replace("_", "-")
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", str(value)) is None:
            parser.error(f"{option} must be YYYY-MM-DD")
        try:
            parsed_date = datetime_lib.date.fromisoformat(value)
        except ValueError:
            parser.error(f"{option} must be YYYY-MM-DD")
        if parsed_date.isoformat() != value:
            parser.error(f"{option} must be YYYY-MM-DD")
        setattr(args, attribute, parsed_date)
    if args.date_from and args.date_to and args.date_to < args.date_from:
        parser.error("--date-to must not precede --date-from")
    if args.command != "backfill" and (args.date_from or args.date_to):
        parser.error("date selectors are valid only for backfill")
    discovers_catalog = args.command == "discover" or (
        args.command == "backfill" and (args.full_history or args.all_catalog)
    )
    if discovers_catalog and args.as_of_date is None:
        parser.error("catalog discovery requires --as-of-date YYYY-MM-DD")
    if args.as_of_date is not None and not discovers_catalog:
        parser.error(
            "--as-of-date is valid only for discover or catalog-expanding backfill"
        )
    if args.command not in {"backfill", "replay"} and args.game_id:
        parser.error("match selectors are valid only for backfill or replay")
    return scopes


def _configure_transport_environment(args: argparse.Namespace) -> None:
    """Project validated CLI authority into the transport's process env."""

    os.environ["WHOSCORED_TRANSPORT_POLICY"] = str(args.transport_policy)
    # The runner has no filtering-proxy or signing authority.  Remove legacy
    # origins and authority secrets before any source transport can observe them.
    for name in _RUNNER_FORBIDDEN_AUTHORITY_ENV_NAMES:
        os.environ.pop(name, None)


def _load_runtime() -> Any:
    """Import storage-heavy runtime classes only after CLI validation."""
    from scrapers.whoscored.service import WhoScoredIngestService

    return WhoScoredIngestService


def _new_repository() -> Any:
    """Construct the persisted-catalog repository lazily.

    Keeping this import out of DAG parsing is important: Trino and PyArrow are
    installed in the Airflow image, not in lightweight DAG inspection tools.
    """
    from scrapers.whoscored.repository import WhoScoredRepository

    return WhoScoredRepository()


@contextmanager
def _closing_repository(repository: Any):
    try:
        yield repository
    finally:
        closer = getattr(repository, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:
                logger.debug("WhoScored repository close failed", exc_info=True)


def _scope_value(value: Any) -> RunnerScope:
    """Project a domain/catalog scope into the runner's stable wire type."""
    scope = getattr(value, "scope", value)
    competition_id = getattr(scope, "competition_id", None)
    season_id = getattr(scope, "season_id", None)
    if competition_id is None or season_id is None:
        raise TypeError(f"catalog returned an invalid scope object: {value!r}")
    return RunnerScope(str(competition_id), str(season_id))


def _persisted_scope_index(
    repository: Any, *, active_only: bool
) -> dict[str, tuple[RunnerScope, Any]]:
    """Read eligible scopes from Bronze and fail closed on bad catalog data."""
    values = repository.list_catalog_scopes(
        active_only=active_only,
        include_quarantined=False,
    )
    index: dict[str, tuple[RunnerScope, Any]] = {}
    for value in values:
        wire = _scope_value(value)
        if wire.spec in index:
            raise RuntimeError(
                f"persisted WhoScored catalog contains duplicate scope {wire.spec}"
            )
        index[wire.spec] = (wire, value)
    if not index:
        qualifier = "active " if active_only else ""
        raise RuntimeError(
            f"persisted WhoScored catalog has no eligible {qualifier}scopes; "
            "run discover and resolve quarantined rows"
        )
    return index


def resolve_daily_scope_specs() -> list[str]:
    """Public DAG helper: return the deterministic daily denominator scopes.

    This function is intentionally called by an Airflow *task*, never while a
    DAG file is imported.  A missing catalog therefore produces a visible task
    failure instead of an Airflow import error or a silent six-league fallback.
    """
    repository = _new_repository()
    _generation, catalog = repository.load_catalog_generation_snapshot()
    return [scope.spec for scope, _runtime in _select_denominator_scopes(catalog)]


def _select_denominator_scopes(catalog: Any) -> list[tuple[RunnerScope, Any]]:
    """Daily scopes = explicit denominator + probe scopes (#1474).

    The catalog keeps every eligible scope (``active_scopes`` is untouched);
    only the daily selection narrows to the class-A tournaments (current and
    just finished season) and the scopes still being probed.
    """
    from scrapers.whoscored.catalog import (
        denominator_scopes,
        missing_probe_specs,
    )

    missing = missing_probe_specs(catalog)
    if missing:
        logger.warning(
            "WhoScored probe scopes absent from the catalog: %s", ", ".join(missing)
        )
    selected = [(_scope_value(value), value) for value in denominator_scopes(catalog)]
    if not selected:
        raise RuntimeError("WhoScored denominator selected no catalog scopes")
    return selected


def _active_scopes_first(
    selected: Sequence[tuple[RunnerScope, Any]], catalog: Any
) -> list[tuple[RunnerScope, Any]]:
    """Order active scopes first, keeping the spec order inside each group.

    Weekly stage feeds of a finished season are rarely due, while one large
    finished partition can stop the whole run.  Active seasons go first so
    they get their weekly xG even when a later finished scope fails.
    """
    try:
        active = {season.scope.spec for season in catalog.active_scopes()}
    except Exception:  # noqa: BLE001 - ordering is best effort only
        logger.warning("WhoScored stage order: catalog activity unavailable")
        return list(selected)
    return sorted(selected, key=lambda item: item[0].spec not in active)


def _select_persisted_scopes(
    repository: Any,
    requested: Sequence[RunnerScope],
    *,
    active_only: bool,
) -> list[tuple[RunnerScope, Any]]:
    index = _persisted_scope_index(repository, active_only=active_only)
    if not requested:
        return [index[key] for key in sorted(index)]
    selected: list[tuple[RunnerScope, Any]] = []
    for scope in requested:
        try:
            selected.append(index[scope.spec])
        except KeyError as exc:
            qualifier = "active " if active_only else ""
            raise ValueError(
                f"scope {scope.spec!r} is not an eligible {qualifier}scope in "
                "the persisted WhoScored catalog"
            ) from exc
    return selected


def _select_catalog_snapshot_scopes(
    catalog: Any,
    requested: Sequence[RunnerScope],
    *,
    active_only: bool,
) -> list[tuple[RunnerScope, Any]]:
    """Select scopes from an already generation-pinned catalog object."""
    values = catalog.eligible_scopes(active_only=active_only)
    index: dict[str, tuple[RunnerScope, Any]] = {}
    for value in values:
        wire = _scope_value(value)
        if wire.spec in index:
            raise RuntimeError(f"catalog snapshot contains duplicate scope {wire.spec}")
        index[wire.spec] = (wire, value)
    if not index:
        raise RuntimeError("catalog snapshot has no eligible scopes")
    if not requested:
        return [index[key] for key in sorted(index)]
    selected: list[tuple[RunnerScope, Any]] = []
    for scope in requested:
        try:
            selected.append(index[scope.spec])
        except KeyError as exc:
            raise ValueError(
                f"scope {scope.spec!r} is not eligible in the pinned catalog snapshot"
            ) from exc
    return selected


@contextmanager
def _transport_scope_environment(scope: RunnerScope, entity: str):
    """Attach scope/entity identity before a transport reads Airflow context."""
    previous_scope = os.environ.get("WHOSCORED_SCOPE")
    previous_entity = os.environ.get("WHOSCORED_ENTITY")
    os.environ["WHOSCORED_SCOPE"] = scope.spec
    os.environ["WHOSCORED_ENTITY"] = entity
    try:
        yield
    finally:
        if previous_scope is None:
            os.environ.pop("WHOSCORED_SCOPE", None)
        else:
            os.environ["WHOSCORED_SCOPE"] = previous_scope
        if previous_entity is None:
            os.environ.pop("WHOSCORED_ENTITY", None)
        else:
            os.environ["WHOSCORED_ENTITY"] = previous_entity


def _new_report(command: str, scopes: Iterable[RunnerScope]) -> dict[str, Any]:
    started = _utc_now_iso()
    return {
        "schema_version": REPORT_SCHEMA_VERSION,
        "run_id": uuid.uuid4().hex,
        "airflow": {
            "dag_id": os.environ.get("AIRFLOW_CTX_DAG_ID"),
            "dag_run_id": os.environ.get("AIRFLOW_CTX_DAG_RUN_ID"),
            "task_id": os.environ.get("AIRFLOW_CTX_TASK_ID"),
            "try_number": os.environ.get("AIRFLOW_CTX_TRY_NUMBER"),
            # Airflow leaves this unset for non-mapped tasks; -1 is its
            # convention.  Outside Airflow the identity stays fully empty.
            "map_index": os.environ.get(
                "AIRFLOW_CTX_MAP_INDEX",
                "-1" if os.environ.get("AIRFLOW_CTX_TASK_ID") else None,
            ),
        },
        "status": "running",
        "command": command,
        "started_at": started,
        "finished_at": None,
        "scopes": [
            {
                "scope": scope.spec,
                "competition_id": scope.competition_id,
                "season_id": scope.season_id,
                "status": "pending",
                "entities": {},
                "errors": [],
            }
            for scope in scopes
        ],
        "entities": {},
        "rows": 0,
        "row_counts_complete": True,
        "errors": [],
        "error_details": [],
        "tables": [],
        "tables_by_entity": {},
        "traffic": {},
        "traffic_by_scope": {},
        "queue": None,
        "catalog_batch_id": None,
        "catalog_payload_sha256": None,
        "catalog_raw_provenance_sha256": None,
        "technical_exclusion_audit_sha256": None,
        "catalog_as_of_date": None,
        "parent_catalog_batch_id": None,
        "parent_catalog_payload_sha256": None,
        "parent_catalog_raw_provenance_sha256": None,
        "profile_candidates": None,
        "match_candidates": None,
        "producer_commits": {
            "schema_version": 1,
            "scope": [],
            "match": [],
            "match_not_available": [],
            "preview": [],
            "preview_not_available": [],
            "profile": [],
            "profile_not_available": [],
        },
        "producer_attempts": {
            "schema_version": 1,
            "match": [],
            "preview": [],
            "profile": [],
        },
        "transport_policy": "direct_only",
    }


def _bind_report_transport_identity(
    report: MutableMapping[str, Any], args: argparse.Namespace
) -> None:
    """Preserve the transport identity whenever catalog selection rebuilds a report."""

    report["direct_only"] = bool(args.direct_only)
    report["transport_policy"] = args.transport_policy
    report["catalog_batch_id"] = args.catalog_batch_id


def _scope_record(report: Mapping[str, Any], scope: RunnerScope) -> dict[str, Any]:
    return next(item for item in report["scopes"] if item["scope"] == scope.spec)


def _is_retryable(exc: BaseException) -> bool:
    explicit = getattr(exc, "retryable", None)
    if explicit is not None:
        return bool(explicit)
    name = type(exc).__name__.lower()
    return any(
        marker in name
        for marker in ("timeout", "connection", "cloudflare", "temporary")
    )


def _record_error(
    report: dict[str, Any],
    scope_record: dict[str, Any],
    scope: RunnerScope,
    entity: str,
    exc: BaseException,
) -> None:
    retryable = _is_retryable(exc)
    message = f"{entity} [{scope.spec}]: {exc}"
    detail = {
        "scope": scope.spec,
        "entity": entity,
        "type": type(exc).__name__,
        "message": str(exc),
        "retryable": retryable,
    }
    report["errors"].append(message)
    report["error_details"].append(detail)
    scope_record["errors"].append(detail)
    logger.error(
        "WhoScored %s failed for %s: %s",
        entity,
        scope.spec,
        exc,
        exc_info=not isinstance(exc, RetryableWork),
    )


def _table_for_entity(entity: str, tables: Sequence[str]) -> Optional[str]:
    expected = TABLE_NAME_BY_ENTITY.get(entity)
    if expected is None:
        return None
    return next(
        (table for table in tables if table.rsplit(".", 1)[-1] == expected),
        None,
    )


def _merge_producer_commits(
    report: MutableMapping[str, Any],
    raw_commits: Any,
    *,
    report_projection: bool = False,
) -> None:
    """Merge only canonical, exact producer commit identities."""

    if raw_commits is None:
        raw_commits = {}
    if not isinstance(raw_commits, Mapping):
        raise ValueError("producer committed batch ids must be an object")
    expected_keys = set(_PRODUCER_COMMIT_PATTERNS)
    if report_projection:
        if raw_commits.get("schema_version") != 1:
            raise ValueError("child producer commit schema is invalid")
        if set(raw_commits) != {"schema_version", *expected_keys}:
            raise ValueError("child producer commit fields are invalid")
    elif set(raw_commits) - expected_keys:
        raise ValueError("producer returned an unknown committed batch kind")

    target = report["producer_commits"]
    for kind, pattern in _PRODUCER_COMMIT_PATTERNS.items():
        values = raw_commits.get(kind, [])
        if not isinstance(values, list):
            raise ValueError(f"producer {kind} committed batches must be a list")
        if len(values) != len(set(values)):
            raise ValueError(f"producer {kind} committed batches contain duplicates")
        for batch_id in values:
            if not isinstance(batch_id, str) or pattern.fullmatch(batch_id) is None:
                raise ValueError(f"producer {kind} committed batch id is invalid")
            if batch_id in target[kind]:
                raise ValueError(
                    f"producer {kind} committed batch id was reported twice"
                )
            target[kind].append(batch_id)


def _merge_producer_attempts(
    report: MutableMapping[str, Any],
    raw_attempts: Any,
    *,
    scope: Optional[str] = None,
    report_projection: bool = False,
) -> None:
    if raw_attempts is None:
        raw_attempts = {}
    if not isinstance(raw_attempts, Mapping):
        raise ValueError("producer attempted snapshots must be an object")
    if report_projection:
        if (
            type(raw_attempts.get("schema_version")) is not int
            or raw_attempts.get("schema_version") != 1
            or set(raw_attempts) != {"schema_version", *_PRODUCER_ATTEMPT_KINDS}
        ):
            raise ValueError("child producer attempted snapshot fields are invalid")
        sources = {kind: raw_attempts[kind] for kind in _PRODUCER_ATTEMPT_KINDS}
    else:
        if set(raw_attempts) - set(_PRODUCER_ATTEMPT_KINDS):
            raise ValueError("producer returned an unknown attempted snapshot kind")
        if not isinstance(scope, str) or not scope:
            raise ValueError("producer attempted snapshot has no scope")
        sources = {
            kind: ([{**snapshot, "scope": scope}] if kind in raw_attempts else [])
            for kind, snapshot in raw_attempts.items()
        }

    target = report["producer_attempts"]
    for kind in _PRODUCER_ATTEMPT_KINDS:
        records = sources.get(kind, [])
        if not isinstance(records, list):
            raise ValueError(f"producer {kind} attempted snapshots must be a list")
        for record in records:
            if (
                not isinstance(record, Mapping)
                or set(record) != {"schema_version", "scope", "count", "payload_sha256"}
                or type(record.get("schema_version")) is not int
                or record.get("schema_version") != 1
                or not isinstance(record.get("scope"), str)
                or not record.get("scope")
                or type(record.get("count")) is not int
                or record["count"] < 0
                or not isinstance(record.get("payload_sha256"), str)
                or _SHA256.fullmatch(record["payload_sha256"]) is None
            ):
                raise ValueError(f"producer {kind} attempted snapshot is invalid")
            normalized = dict(record)
            if normalized in target[kind]:
                raise ValueError(
                    f"producer {kind} attempted snapshot was reported twice"
                )
            target[kind].append(normalized)


def _clear_scope_retryable_error(
    report: MutableMapping[str, Any],
    scope_record: MutableMapping[str, Any],
    scope_spec: str,
    entity: str,
) -> None:
    """Drop prior RetryableWork errors for *(scope_spec, entity)* before recording retry outcome."""
    removed_messages = {
        str(err.get("message") or "")
        for err in scope_record["errors"]
        if err.get("scope") == scope_spec
        and err.get("entity") == entity
        and err.get("retryable") is True
        and err.get("type") == "RetryableWork"
    }
    if not removed_messages:
        return
    scope_record["errors"] = [
        err
        for err in scope_record["errors"]
        if not (
            err.get("scope") == scope_spec
            and err.get("entity") == entity
            and err.get("retryable") is True
            and err.get("type") == "RetryableWork"
        )
    ]
    report["error_details"] = [
        err
        for err in report["error_details"]
        if not (
            err.get("scope") == scope_spec
            and err.get("entity") == entity
            and err.get("retryable") is True
            and err.get("type") == "RetryableWork"
        )
    ]
    removed_texts = {f"{entity} [{scope_spec}]: {msg}" for msg in removed_messages}
    report["errors"] = [msg for msg in report["errors"] if msg not in removed_texts]


def _merge_result(
    report: dict[str, Any],
    result: Any,
    *,
    scope_record: dict[str, Any],
    is_retry: bool = False,
) -> None:
    """Merge a typed service result into the stable report-v2 projection."""
    _merge_producer_commits(
        report,
        getattr(result, "committed_batches", {}),
    )
    if not is_retry:
        _merge_producer_attempts(
            report,
            getattr(result, "attempted_snapshots", {}),
            scope=str(result.scope),
        )
    tables = list(dict.fromkeys(str(table) for table in result.tables))
    for table in tables:
        if table not in report["tables"]:
            report["tables"].append(table)

    for entity, raw_rows in result.counts.items():
        rows = int(raw_rows)
        table = _table_for_entity(str(entity), tables)
        current = report["entities"].setdefault(
            str(entity),
            {"table": table, "rows_written": 0, "counts_complete": True},
        )
        if table:
            current["table"] = table
            report["tables_by_entity"][str(entity)] = table
        current["rows_written"] += rows
        report["rows"] += rows
        existing_scope_entity = scope_record["entities"].get(str(entity))
        scope_rows = (
            int(existing_scope_entity.get("rows_written", 0)) + rows
            if isinstance(existing_scope_entity, Mapping)
            else rows
        )
        scope_record["entities"][str(entity)] = {
            "table": table,
            "rows_written": scope_rows,
        }

    # Keep the service's xG denominator and outcomes per scope, including
    # partial failures and deferred work. Export only these operational fields;
    # unrelated service metadata is not part of the report contract.
    metadata = getattr(result, "metadata", {})
    if getattr(result, "entity", None) == "stages":
        stage_xg = {
            key: list(metadata[key]) if isinstance(metadata[key], list) else metadata[key]
            for key in (
                "source_stage_ids",
                "source_stage_count",
                "feed_policy",
                "stage_xg_checked",
                "stage_xg_retained",
                "stage_xg_deferred",
                "stage_xg_redirected",
                "stage_xg_shrink_retained",
            )
            if key in metadata
        }
        if stage_xg:
            scope_record["stage_xg"] = stage_xg

    # Surface the match backlog metric (set only by ``sync_matches``) at the
    # top level. Accumulate across scopes so a multi-scope run reports the whole
    # run's un-fetched backlog, not just the last scope. Pure observability.
    backlog = metadata.get("match_candidates")
    if not is_retry and isinstance(backlog, Mapping):
        existing = report.get("match_candidates")
        base = existing if isinstance(existing, Mapping) else {}
        report["match_candidates"] = {
            "schema_version": 1,
            "count": int(base.get("count", 0)) + int(backlog.get("count", 0)),
            "attempted": int(base.get("attempted", 0))
            + int(backlog.get("attempted", 0)),
            "remaining": int(base.get("remaining", 0))
            + int(backlog.get("remaining", 0)),
        }


def _record_result_state(
    report: dict[str, Any],
    scope_record: dict[str, Any],
    scope: RunnerScope,
    operation: str,
    result: Any,
) -> None:
    if result.errors:
        _record_error(
            report,
            scope_record,
            scope,
            operation,
            RuntimeError("; ".join(str(item) for item in result.errors)),
        )
    elif result.retryable:
        _record_error(
            report,
            scope_record,
            scope,
            operation,
            RetryableWork(
                f"{result.entity} retryable ids: "
                + ", ".join(str(item) for item in result.retryable)
            ),
        )
    elif getattr(result, "terminal", None):
        _record_error(
            report,
            scope_record,
            scope,
            operation,
            RuntimeError(
                f"{result.entity} terminal ids: "
                + ", ".join(str(item) for item in result.terminal)
            ),
        )


def _merge_traffic(target: MutableMapping[str, Any], source: Mapping[str, Any]) -> None:
    """Add counters recursively while preserving non-additive diagnostics."""
    for key, value in source.items():
        if isinstance(value, Mapping):
            child = target.setdefault(key, {})
            if isinstance(child, MutableMapping):
                _merge_traffic(child, value)
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            target[key] = target.get(key, 0) + value
        elif isinstance(value, list):
            target.setdefault(key, []).extend(value)
        else:
            target[key] = value


def _operations(command: str, daily_part: str = "matches") -> tuple[str, ...]:
    if command == "daily":
        if daily_part == "stages":
            return ("stages",)
        return ("schedule", "previews", "matches")
    raise AssertionError(f"workflow {command!r} has no implicit entity sequence")


def _weekly_gate_open(slot: datetime_lib.datetime) -> bool:
    return (
        slot.weekday() == WEEKLY_GATE_WEEKDAY
        and slot.hour < WEEKLY_GATE_BEFORE_HOUR_UTC
    )


def _invoke(
    service: Any,
    operation: str,
    args: argparse.Namespace,
    *,
    profile_scopes: Optional[Sequence[Any]] = None,
    profile_player_ids: Optional[Sequence[int]] = None,
) -> Any:
    if operation == "schedule":
        return service.sync_schedule()
    if operation == "stages":
        return service.sync_stage_feeds()
    if operation == "previews":
        preview_ids = getattr(
            args,
            "_preview_ids",
            getattr(args, "_match_ids", None),
        )
        return service.sync_previews(
            match_ids=preview_ids,
            force_replay=bool(getattr(args, "_force_replay", False)),
        )
    if operation == "matches":
        match_ids = getattr(args, "_match_ids", None)
        # An explicit empty tuple is an exact signed zero-target workload, not
        # permission to fall back to a fresh mutable candidate query.
        daily_incremental = args.command == "daily" and match_ids is None
        match_kwargs: dict[str, Any] = {
            "match_ids": match_ids,
            "limit": (
                args.max_matches
                if args.max_matches is not None
                else DAILY_MATCH_LIMIT_PER_SCOPE
                if daily_incremental
                else None
            ),
            "force_replay": bool(getattr(args, "_force_replay", False)),
        }
        if daily_incremental and getattr(args, "split_lanes", "false") == "true":
            match_kwargs["lane"] = "current"
        if bool(getattr(args, "_historical_replay", False)):
            match_kwargs["historical_replay"] = True
        return service.sync_matches(**match_kwargs)
    if operation == "profiles":
        kwargs: dict[str, Any] = {
            "limit": int(args.profiles_limit),
            "candidate_scopes": profile_scopes,
        }
        if profile_player_ids is not None:
            kwargs["player_ids"] = list(profile_player_ids)
        return service.sync_profiles(
            **kwargs,
        )
    raise AssertionError(f"Unknown WhoScored operation: {operation}")


def _set_scope_status(scope_record: dict[str, Any]) -> None:
    errors = scope_record["errors"]
    if not errors:
        scope_record["status"] = "success"
    elif all(error["retryable"] for error in errors):
        scope_record["status"] = "retryable"
    else:
        scope_record["status"] = "failed"


def _snapshot_traffic(source: Mapping[str, Any]) -> dict[str, Any]:
    snapshot: dict[str, Any] = {}
    for key, value in source.items():
        if isinstance(value, Mapping):
            snapshot[key] = _snapshot_traffic(value)
        elif isinstance(value, list):
            snapshot[key] = list(value)
        else:
            snapshot[key] = value
    return snapshot


def _diff_traffic(
    after: Mapping[str, Any], before: Mapping[str, Any]
) -> dict[str, Any]:
    delta: dict[str, Any] = {}
    for key, value in after.items():
        prev = before.get(key)
        if isinstance(value, Mapping):
            prev_map = prev if isinstance(prev, Mapping) else {}
            sub = _diff_traffic(value, prev_map)
            if sub:
                delta[key] = sub
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            prev_num = (
                prev
                if isinstance(prev, (int, float)) and not isinstance(prev, bool)
                else 0
            )
            diff = value - prev_num
            if diff != 0:
                delta[key] = diff
        elif isinstance(value, list):
            prev_len = len(prev) if isinstance(prev, list) else 0
            if len(value) > prev_len:
                delta[key] = list(value[prev_len:])
        elif value != prev:
            delta[key] = value
    return delta


def _collect_traffic(
    report: dict[str, Any],
    scope: RunnerScope,
    service: Any,
    *,
    baseline: Optional[Mapping[str, Any]] = None,
) -> None:
    try:
        raw_traffic = service.traffic_stats() or {}
    except Exception as exc:
        logger.warning("traffic_stats failed for %s: %s", scope.spec, exc)
        raw_traffic = {}
    traffic = (
        _diff_traffic(raw_traffic, baseline)
        if baseline is not None and isinstance(raw_traffic, Mapping)
        else raw_traffic
    )
    existing = report["traffic_by_scope"].get(scope.spec)
    if isinstance(existing, MutableMapping) and isinstance(traffic, Mapping):
        _merge_traffic(existing, traffic)
    else:
        report["traffic_by_scope"][scope.spec] = traffic
    if isinstance(traffic, Mapping):
        _merge_traffic(report["traffic"], traffic)


def _report_bytes(report: Mapping[str, Any]) -> bytes:
    return json.dumps(
        report,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _airflow_attempt_report_identity(
    output: Path, report: Mapping[str, Any]
) -> tuple[str, str] | None:
    airflow = report.get("airflow")
    if not isinstance(airflow, Mapping):
        return None
    dag_id = airflow.get("dag_id")
    run_id = airflow.get("dag_run_id")
    task_id = airflow.get("task_id")
    raw_map_index = airflow.get("map_index")
    raw_try_number = airflow.get("try_number")
    if all(
        value in (None, "")
        for value in (dag_id, run_id, task_id, raw_map_index, raw_try_number)
    ):
        return None
    try:
        map_index = int(raw_map_index)
        try_number = int(raw_try_number)
    except (TypeError, ValueError) as exc:
        raise ValueError("invalid Airflow report attempt identity") from exc
    if (
        not isinstance(dag_id, str)
        or not dag_id
        or not isinstance(run_id, str)
        or not run_id
        or not isinstance(task_id, str)
        or not task_id
        or map_index < -1
        or try_number < 1
    ):
        raise ValueError("invalid Airflow report attempt identity")
    identity = {
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "map_index": map_index,
        "try_number": try_number,
        "output_name": output.name,
    }
    identity_sha256 = hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return identity_sha256, output.name


def _write_bytes_atomically(path: Path, payload: bytes, *, replace: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    fd_open = True
    try:
        os.fchmod(fd, 0o640)
        with os.fdopen(fd, "wb") as handle:
            fd_open = False
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            try:
                os.link(temporary, path)
            except FileExistsError:
                if path.read_bytes() != payload:
                    raise RuntimeError("conflicting immutable WhoScored attempt report")
            os.unlink(temporary)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if fd_open:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _write_report(path: str, report: Mapping[str, Any]) -> None:
    """Atomically publish the JSON result so callbacks never read half a file."""
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    payload = _report_bytes(report)
    attempt_identity = _airflow_attempt_report_identity(output, report)
    if attempt_identity is not None:
        identity_sha256, output_name = attempt_identity
        report_sha256 = hashlib.sha256(payload).hexdigest()
        sidecar = output.with_name(
            f"{output_name}.attempt-{identity_sha256}-{report_sha256}.json"
        )
        prefix = f"{output_name}.attempt-{identity_sha256}-"
        conflicts = [
            candidate
            for candidate in output.parent.iterdir()
            if candidate != sidecar
            and candidate.name.startswith(prefix)
            and candidate.name.endswith(".json")
        ]
        if conflicts:
            raise RuntimeError("conflicting immutable WhoScored attempt report")
        _write_bytes_atomically(sidecar, payload, replace=False)
    # Reports contain operational metadata, not secrets, and are readable by
    # the shared root-group on the host/Airflow log volume.
    _write_bytes_atomically(output, payload, replace=True)


def _proxy_unavailable_type() -> type:
    from scrapers.whoscored.transport import ProxyUnavailable

    return ProxyUnavailable


def _mark_source_unavailable(
    report: dict[str, Any],
    exc: BaseException,
    scope_record: Optional[dict[str, Any]] = None,
) -> None:
    """Record a dead-pool stop; no scope error rows, no retry bookkeeping."""
    scope = scope_record["scope"] if scope_record is not None else None
    report["source_unavailable"] = {
        "scope": scope,
        "type": type(exc).__name__,
        "message": str(exc),
    }
    report["errors"].append(f"source_unavailable [{scope or '-'}]: {exc}")
    if scope_record is not None:
        scope_record["status"] = "source_unavailable"
    logger.error("WhoScored source unavailable at %s: %s", scope or "-", exc)


def _finish(report: dict[str, Any], output: str) -> int:
    retryable_errors = [item for item in report["error_details"] if item["retryable"]]
    fatal_errors = [item for item in report["error_details"] if not item["retryable"]]
    if report.get("source_unavailable"):
        report["status"] = "source_unavailable"
        exit_code = SOURCE_UNAVAILABLE_EXIT_CODE
    elif fatal_errors:
        report["status"] = "failed"
        exit_code = 1
    elif retryable_errors:
        report["status"] = "retryable"
        exit_code = 2
    else:
        report["status"] = "success"
        exit_code = 0
    report["finished_at"] = _utc_now_iso()
    _write_report(output, report)
    match_backlog = report.get("match_candidates") or {}
    logger.info(
        "WhoScored run complete: status=%s scopes=%d rows=%d errors=%d "
        "match_backlog_remaining=%s stage_xg_redirected=%d stage_xg_shrink_retained=%d "
        "stage_xg_deferred=%d",
        report["status"],
        len(report["scopes"]),
        report["rows"],
        len(report["errors"]),
        match_backlog.get("remaining"),
        sum(
            len(scope.get("stage_xg", {}).get("stage_xg_redirected", []))
            for scope in report["scopes"]
        ),
        sum(
            len(scope.get("stage_xg", {}).get("stage_xg_shrink_retained", []))
            for scope in report["scopes"]
        ),
        sum(
            len(scope.get("stage_xg", {}).get("stage_xg_deferred", []))
            for scope in report["scopes"]
        ),
    )
    print(json.dumps(report, ensure_ascii=False))
    return exit_code


def _merge_unscoped_result(report: dict[str, Any], result: Any) -> None:
    """Merge discovery output, which intentionally has no competition scope."""
    metadata = getattr(result, "metadata", None)
    result_errors = list(getattr(result, "errors", ()))
    identity_keys = {
        "catalog_batch_id",
        "catalog_payload_sha256",
        "catalog_raw_provenance_sha256",
        "technical_exclusion_audit_sha256",
        "catalog_as_of_date",
    }
    has_identity = isinstance(metadata, Mapping) and bool(identity_keys & set(metadata))
    if has_identity or not result_errors:
        if not isinstance(metadata, Mapping):
            raise ValueError("discovery result has no catalog identity metadata")
        batch_id = str(metadata.get("catalog_batch_id") or "")
        if _SAFE_QUEUE_ID.fullmatch(batch_id) is None:
            raise ValueError("discovery result has invalid catalog batch id")
        identity: dict[str, Any] = {"catalog_batch_id": batch_id}
        for key in (
            "catalog_payload_sha256",
            "catalog_raw_provenance_sha256",
            "technical_exclusion_audit_sha256",
        ):
            value = str(metadata.get(key) or "")
            if _SHA256.fullmatch(value) is None:
                raise ValueError(f"discovery result has invalid {key}")
            identity[key] = value
        raw_as_of = metadata.get("catalog_as_of_date")
        if isinstance(raw_as_of, datetime_lib.datetime):
            raise ValueError("discovery result catalog as-of must be a date")
        if isinstance(raw_as_of, datetime_lib.date):
            as_of_date = raw_as_of.isoformat()
        else:
            as_of_date = str(raw_as_of or "")
        try:
            parsed_as_of = datetime_lib.date.fromisoformat(as_of_date)
        except ValueError as exc:
            raise ValueError("discovery result has invalid catalog as-of date") from exc
        if parsed_as_of.isoformat() != as_of_date:
            raise ValueError("discovery result has non-canonical catalog as-of date")
        identity["catalog_as_of_date"] = as_of_date

        parent_values = {
            key: metadata.get(key)
            for key in (
                "parent_catalog_batch_id",
                "parent_catalog_payload_sha256",
                "parent_catalog_raw_provenance_sha256",
            )
        }
        if any(value is not None for value in parent_values.values()):
            parent_batch = str(parent_values["parent_catalog_batch_id"] or "")
            if _SAFE_QUEUE_ID.fullmatch(parent_batch) is None:
                raise ValueError("discovery result has invalid parent catalog batch id")
            for key in (
                "parent_catalog_payload_sha256",
                "parent_catalog_raw_provenance_sha256",
            ):
                if _SHA256.fullmatch(str(parent_values[key] or "")) is None:
                    raise ValueError(f"discovery result has invalid {key}")
        identity.update(parent_values)
        report.update(identity)
    tables = list(dict.fromkeys(str(table) for table in result.tables))
    for table in tables:
        if table not in report["tables"]:
            report["tables"].append(table)
    for entity, raw_rows in result.counts.items():
        rows = int(raw_rows)
        table = _table_for_entity(str(entity), tables)
        report["entities"][str(entity)] = {
            "table": table,
            "rows_written": rows,
            "counts_complete": True,
        }
        report["rows"] += rows
    for message in result_errors:
        report["errors"].append(f"discover: {message}")
        report["error_details"].append(
            {
                "scope": None,
                "entity": "discover",
                "type": "RuntimeError",
                "message": str(message),
                "retryable": False,
            }
        )
    retryable = list(getattr(result, "retryable", ()))
    if retryable:
        message = "discovery retryable ids: " + ", ".join(map(str, retryable))
        report["errors"].append(message)
        report["error_details"].append(
            {
                "scope": None,
                "entity": "discover",
                "type": "RetryableWork",
                "message": message,
                "retryable": True,
            }
        )
    terminal = list(getattr(result, "terminal", ()))
    if terminal:
        message = "discovery terminal ids: " + ", ".join(map(str, terminal))
        report["errors"].append(message)
        report["error_details"].append(
            {
                "scope": None,
                "entity": "discover",
                "type": "RuntimeError",
                "message": message,
                "retryable": False,
            }
        )
    traffic = getattr(result, "traffic", None)
    if isinstance(traffic, Mapping):
        report["traffic_by_scope"]["catalog"] = dict(traffic)
        _merge_traffic(report["traffic"], traffic)


def _run_discover(
    service_cls: Any,
    repository: Any,
    report: dict[str, Any],
    *,
    full_history: bool = False,
    as_of_date: datetime_lib.date,
) -> Any:
    result = service_cls.discover_catalog(
        repository=repository,
        full_history=bool(full_history),
        as_of_date=as_of_date,
    )
    _merge_unscoped_result(report, result)
    return result


def _run_service_operations(
    *,
    service_cls: Any,
    selected: Sequence[tuple[RunnerScope, Any]],
    catalog: Any,
    repository: Any,
    report: dict[str, Any],
    args: argparse.Namespace,
    operations: Sequence[str],
    frozen_scopes: Iterable[str] = (),
) -> None:
    import inspect

    proxy_unavailable = _proxy_unavailable_type()
    daily_matches = args.command == "daily" and args.daily_part == "matches"
    preview_first = set(os.environ.get("WHOSCORED_PREVIEW_FIRST_SCOPES", "").splitlines())
    frozen_set = set(frozen_scopes)
    selected_specs = {scope.spec for scope, _ in selected}
    if selected_specs and frozen_set and selected_specs.issubset(frozen_set):
        logger.info(
            "All %d selected WhoScored scopes are frozen; disabling freeze skip to preserve rule (c) live probe",
            len(selected_specs),
        )
        frozen_set = set()
    try:
        init_params = inspect.signature(service_cls).parameters
    except (TypeError, ValueError):
        init_params = {}
    can_share_transport = "transport" in init_params and "raw_store" in init_params
    retryable_daily_scopes: list[
        tuple[RunnerScope, Any, dict[str, Any], dict[str, list[int]], tuple[str, ...]]
    ] = []
    shared_transport: Any = None
    shared_raw_store: Any = None
    _unprobed = object()
    shared_transport_probed_proxy: Any = _unprobed
    with ExitStack() as shared_stack:
        for scope, runtime_scope in selected:
            scope_record = _scope_record(report, scope)
            if scope.spec in frozen_set and scope.spec not in preview_first:
                _set_scope_status(scope_record)
                continue
            scope_record["status"] = "running"
            # Start with finished games unless matches failed last run in this scope.
            scope_operations = operations
            if daily_matches and scope.spec not in preview_first:
                scope_operations = ("schedule", "matches", "previews")
            scope_retry_ops: dict[str, list[int]] = {}
            scope_remaining_ops: tuple[str, ...] = ()
            traffic_baseline: Optional[dict[str, Any]] = None
            try:
                with _transport_scope_environment(scope, "+".join(operations)):
                    if can_share_transport and shared_transport is not None:
                        if (
                            hasattr(shared_transport, "context")
                            and hasattr(shared_transport.context, "scope")
                        ):
                            try:
                                from scrapers.whoscored.transport import TransportContext

                                shared_transport.context = (
                                    TransportContext.from_env().request_context(
                                        scope=scope.spec
                                    )
                                )
                            except Exception:
                                logger.debug(
                                    "Could not refresh shared transport context for %s",
                                    scope.spec,
                                    exc_info=True,
                                )
                        try:
                            traffic_baseline = _snapshot_traffic(
                                shared_transport.get_traffic_stats() or {}
                            )
                        except Exception:
                            traffic_baseline = {}
                        service_context = service_cls(
                            runtime_scope,
                            catalog=catalog,
                            repository=repository,
                            transport=shared_transport,
                            raw_store=shared_raw_store,
                        )
                    else:
                        service_context = service_cls(
                            runtime_scope,
                            catalog=catalog,
                            repository=repository,
                        )
                        if (
                            can_share_transport
                            and getattr(service_context, "transport", None) is not None
                            and getattr(service_context, "raw_store", None) is not None
                        ):
                            shared_transport = service_context.transport
                            shared_raw_store = service_context.raw_store
                            service_context._owns_transport = False
                            closer = getattr(shared_transport, "close", None)
                            if callable(closer):
                                shared_stack.callback(closer)
                            try:
                                traffic_baseline = _snapshot_traffic(
                                    shared_transport.get_traffic_stats() or {}
                                )
                            except Exception:
                                traffic_baseline = {}
                    with service_context as service:
                        reused_transport = (
                            can_share_transport
                            and shared_transport is not None
                            and getattr(service, "transport", None) is shared_transport
                        )
                        cur_proxy = (
                            getattr(shared_transport, "_pool_proxy_url", None)
                            if reused_transport
                            else None
                        )
                        need_probe = not (
                            reused_transport
                            and shared_transport_probed_proxy is not _unprobed
                            and cur_proxy == shared_transport_probed_proxy
                        )
                        if need_probe:
                            try:
                                # ipify through the pool before every new sticky member.
                                service.probe_egress()
                            except proxy_unavailable:
                                _collect_traffic(
                                    report, scope, service, baseline=traffic_baseline
                                )
                                raise
                            if reused_transport:
                                shared_transport_probed_proxy = getattr(
                                    shared_transport, "_pool_proxy_url", None
                                )
                        for op_idx, operation in enumerate(scope_operations):
                            try:
                                result = _invoke(service, operation, args)
                                _merge_result(report, result, scope_record=scope_record)
                                _record_result_state(
                                    report, scope_record, scope, operation, result
                                )
                                if (
                                    daily_matches
                                    and operation in ("matches", "previews")
                                    and result.retryable
                                    and not result.errors
                                    and not getattr(result, "terminal", None)
                                ):
                                    retry_ids = [
                                        int(item)
                                        for item in result.retryable
                                        if str(item).isdigit()
                                    ]
                                    if (
                                        len(retry_ids) == len(result.retryable)
                                        and 1 <= len(retry_ids) <= DAILY_MATCH_RETRY_MAX_IDS
                                        and all(
                                            bool(err.get("retryable"))
                                            for err in scope_record["errors"]
                                        )
                                    ):
                                        scope_retry_ops[operation] = retry_ids
                                        if operation == "matches":
                                            scope_remaining_ops = tuple(
                                                scope_operations[op_idx + 1 :]
                                            )
                                if scope_record["errors"]:
                                    # Stop this scope on its first failed operation.
                                    # Previews that only reported retryable items
                                    # (no hard error) still let finished matches run:
                                    # a retryable preview must not starve the match
                                    # lane for 12 hours (#WS-81).
                                    if not (
                                        operation == "previews"
                                        and not result.errors
                                        and not getattr(result, "terminal", None)
                                    ):
                                        break
                            except proxy_unavailable:
                                _collect_traffic(
                                    report, scope, service, baseline=traffic_baseline
                                )
                                raise
                            except Exception as exc:
                                _record_error(report, scope_record, scope, operation, exc)
                                break
                        _collect_traffic(
                            report, scope, service, baseline=traffic_baseline
                        )
            except proxy_unavailable as exc:
                # Dead pool: stop the run; this and the remaining scopes are
                # left as they are (no error rows, no retry state).
                _mark_source_unavailable(report, exc, scope_record)
                return
            except Exception as exc:
                _record_error(report, scope_record, scope, "service", exc)
            if scope_retry_ops and all(
                bool(err.get("retryable")) for err in scope_record["errors"]
            ):
                retryable_daily_scopes.append(
                    (
                        scope,
                        runtime_scope,
                        scope_record,
                        scope_retry_ops,
                        scope_remaining_ops,
                    )
                )
            _set_scope_status(scope_record)

    if daily_matches and 0 < len(retryable_daily_scopes) <= DAILY_MATCH_RETRY_MAX_SCOPES:
        def _retry_single_op(
            service: Any,
            scope: RunnerScope,
            scope_record: dict[str, Any],
            op: str,
            ids: list[int],
        ) -> bool:
            id_attr = "_match_ids" if op == "matches" else "_preview_ids"
            retry_args = argparse.Namespace(**vars(args), **{id_attr: list(ids)})
            try:
                retry_result = _invoke(service, op, retry_args)
                _merge_result(
                    report,
                    retry_result,
                    scope_record=scope_record,
                    is_retry=True,
                )
                _clear_scope_retryable_error(report, scope_record, scope.spec, op)
                _record_result_state(report, scope_record, scope, op, retry_result)
                return True
            except proxy_unavailable:
                _collect_traffic(report, scope, service)
                raise
            except Exception as exc:
                _clear_scope_retryable_error(report, scope_record, scope.spec, op)
                _record_error(report, scope_record, scope, op, exc)
                return False

        for scope, runtime_scope, scope_record, retry_ops, remaining_ops in retryable_daily_scopes:
            logger.info(
                "Retrying retryable daily items for %s on a fresh proxy: %s",
                scope.spec,
                retry_ops,
            )
            try:
                with _transport_scope_environment(scope, "daily_retry"):
                    service_context = service_cls(
                        runtime_scope,
                        catalog=catalog,
                        repository=repository,
                    )
                    with service_context as service:
                        try:
                            service.probe_egress()
                        except proxy_unavailable:
                            _collect_traffic(report, scope, service)
                            raise
                        matches_ok = True
                        if "matches" in retry_ops:
                            matches_ok = _retry_single_op(
                                service, scope, scope_record, "matches", retry_ops["matches"]
                            )
                        if (
                            "previews" in retry_ops
                            and all(
                                bool(err.get("retryable"))
                                for err in scope_record["errors"]
                            )
                        ):
                            _retry_single_op(
                                service, scope, scope_record, "previews", retry_ops["previews"]
                            )
                        if (
                            "matches" in retry_ops
                            and matches_ok
                            and not scope_record["errors"]
                            and remaining_ops
                        ):
                            for rem_op in remaining_ops:
                                try:
                                    rem_result = _invoke(service, rem_op, args)
                                    _merge_result(
                                        report, rem_result, scope_record=scope_record
                                    )
                                    _record_result_state(
                                        report, scope_record, scope, rem_op, rem_result
                                    )
                                    if scope_record["errors"] and not (
                                        rem_op == "previews"
                                        and not rem_result.errors
                                        and not getattr(rem_result, "terminal", None)
                                    ):
                                        break
                                except proxy_unavailable:
                                    _collect_traffic(report, scope, service)
                                    raise
                                except Exception as exc:
                                    _record_error(
                                        report, scope_record, scope, rem_op, exc
                                    )
                                    break
                        _collect_traffic(report, scope, service)
            except proxy_unavailable as exc:
                _mark_source_unavailable(report, exc, scope_record)
                return
            except Exception as exc:
                for op in retry_ops:
                    _clear_scope_retryable_error(report, scope_record, scope.spec, op)
                _record_error(report, scope_record, scope, "service", exc)
            _set_scope_status(scope_record)


def _run_global_profiles(
    *,
    service_cls: Any,
    selected: Sequence[tuple[RunnerScope, Any]],
    catalog: Any,
    repository: Any,
    report: dict[str, Any],
    args: argparse.Namespace,
    player_ids: Sequence[int],
    candidate_scopes: Optional[Sequence[Any]] = None,
    probe_egress: bool = False,
) -> None:
    if not selected:
        return
    proxy_unavailable = _proxy_unavailable_type()
    owner, owner_runtime_scope = selected[0]
    owner_record = _scope_record(report, owner)
    if owner_record["status"] == "pending":
        owner_record["status"] = "running"
    try:
        with _transport_scope_environment(owner, "profiles"):
            service_context = service_cls(
                owner_runtime_scope,
                catalog=catalog,
                repository=repository,
            )
            with service_context as service:
                if probe_egress:
                    try:
                        service.probe_egress()
                    except proxy_unavailable:
                        _collect_traffic(report, owner, service)
                        raise
                profile_args = argparse.Namespace(**vars(args))
                result = _invoke(
                    service,
                    "profiles",
                    profile_args,
                    profile_scopes=(
                        list(candidate_scopes)
                        if candidate_scopes is not None
                        else [item[1] for item in selected]
                    ),
                    profile_player_ids=player_ids,
                )
                profile_snapshot = report.get("profile_candidates")
                if isinstance(profile_snapshot, MutableMapping):
                    profile_snapshot["attempted"] = int(result.attempted)
                _merge_result(report, result, scope_record=owner_record)
                _record_result_state(
                    report, owner_record, owner, "player_profile", result
                )
                _collect_traffic(report, owner, service)
    except proxy_unavailable as exc:
        _mark_source_unavailable(report, exc, owner_record)
        for scope, _ in selected[1:]:
            record = _scope_record(report, scope)
            if record["status"] == "pending":
                record["status"] = "source_unavailable"
                record["delegated_to"] = owner.spec
        return
    except Exception as exc:
        _record_error(report, owner_record, owner, "profiles", exc)
    _set_scope_status(owner_record)
    for scope, _ in selected[1:]:
        record = _scope_record(report, scope)
        if record["status"] == "pending":
            record["status"] = owner_record["status"]
            record["delegated_to"] = owner.spec


def _freeze_daily_profile_candidates(
    *,
    repository: Any,
    selected: Sequence[tuple[RunnerScope, Any]],
    expected_count: int,
    expected_sha256: str,
) -> tuple[int, ...]:
    """Verify the Airflow plan before constructing any source transport."""

    from scrapers.whoscored.profile_policy import daily_profile_candidate_hard_cap
    from scrapers.whoscored.repository import profile_candidate_payload_sha256

    candidate_scopes = tuple(
        getattr(runtime_scope, "scope", runtime_scope)
        for _wire_scope, runtime_scope in selected
    )
    snapshot = repository.profile_candidate_snapshot(
        scopes=candidate_scopes,
        hard_cap=daily_profile_candidate_hard_cap(),
    )
    player_ids = tuple(snapshot.player_ids)
    actual_sha256 = profile_candidate_payload_sha256(player_ids)
    if len(player_ids) != snapshot.count or actual_sha256 != snapshot.payload_sha256:
        raise RuntimeError("WhoScored repository returned an invalid profile snapshot")
    if snapshot.count != expected_count or snapshot.payload_sha256 != expected_sha256:
        raise RuntimeError(
            "WhoScored profile candidate snapshot changed before source work: "
            f"expected_count={expected_count}, actual_count={snapshot.count}, "
            f"expected_sha256={expected_sha256}, "
            f"actual_sha256={snapshot.payload_sha256}"
        )
    return player_ids


def _selector_identity(
    scopes: Sequence[RunnerScope],
    game_ids: Sequence[int],
    all_catalog: bool = False,
    date_from: Optional[datetime_lib.date] = None,
    date_to: Optional[datetime_lib.date] = None,
) -> tuple[str, str]:
    selector = {
        "scopes": sorted(scope.spec for scope in scopes),
        "game_ids": sorted({int(value) for value in game_ids}),
        "all_catalog": bool(all_catalog),
        "date_from": date_from.isoformat() if date_from else None,
        "date_to": date_to.isoformat() if date_to else None,
    }
    encoded = json.dumps(selector, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(encoded).hexdigest()
    return digest, f"bf-{digest[:20]}"


def _validate_cli_backfill_deadline(plan: Mapping[str, Any]) -> None:
    provenance = plan.get("provenance")
    if not isinstance(provenance, Mapping):
        raise ValueError("backfill plan has no immutable timing provenance")
    try:
        started = datetime_lib.datetime.fromisoformat(
            str(provenance["backfill_started_at"]).replace("Z", "+00:00")
        )
        deadline = datetime_lib.datetime.fromisoformat(
            str(provenance["backfill_deadline_at"]).replace("Z", "+00:00")
        )
    except (KeyError, ValueError) as exc:
        raise ValueError("backfill plan has invalid timing provenance") from exc
    if started.tzinfo is None:
        started = started.replace(tzinfo=datetime_lib.timezone.utc)
    if deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=datetime_lib.timezone.utc)
    started = started.astimezone(datetime_lib.timezone.utc)
    deadline = deadline.astimezone(datetime_lib.timezone.utc)
    now = datetime_lib.datetime.now(datetime_lib.timezone.utc)
    if (
        not datetime_lib.timedelta(0)
        < deadline - started
        <= datetime_lib.timedelta(days=30)
    ):
        raise ValueError("backfill plan deadline must be within 30 days")
    if now > deadline:
        raise ValueError("backfill plan deadline has expired")


def _history_schema_signature(repository: Any) -> str:
    from scrapers.whoscored.repository import WHOSCORED_ALL_TABLE_CONTRACTS

    payload = {
        "schema": str(getattr(repository, "schema", "bronze")),
        "pyiceberg": bool(getattr(repository, "uses_pyiceberg", False)),
        "contracts": {
            tbl: sorted(cols.items())
            for tbl, cols in sorted(WHOSCORED_ALL_TABLE_CONTRACTS.items())
        },
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _run_history(args, service_cls, report):
    """One history pass: in-process, or ``--workers`` processes (#1481).

    Schema DDL and SQLite migrations run here once, before any worker starts.
    """
    from scrapers.whoscored import history_state

    if args.split_lanes != "true":
        report["history"] = {"reason": "disabled", "attempted": 0}
        return _finish(report, args.output)
    try:
        with _closing_repository(_new_repository()) as repository:
            checkpoint = history_state.HistoryState(HISTORY_STATE_PATH)
            is_real_state = type(checkpoint) is history_state.HistoryState
            if args.worker is None or os.environ.get("WHOSCORED_SCHEMA_READY") != "1":
                if is_real_state:
                    sig = _history_schema_signature(repository)
                    now_ts = time.time()
                    if not checkpoint.schema_ready(sig, now=now_ts):
                        repository.ensure_schema()
                        checkpoint.mark_schema_ready(sig, now=now_ts)
                else:
                    repository.ensure_schema()
                os.environ["WHOSCORED_SCHEMA_READY"] = "1"
            count = _history_workers_for_pool(args.workers) if args.worker is None else 1
            if count > 1:
                if (
                    is_real_state
                    and getattr(repository, "uses_pyiceberg", False) is True
                    and not checkpoint.degraded(now=time.time())
                ):
                    roster_binder = getattr(repository, "bind_history_roster_cache", None)
                    if callable(roster_binder):
                        roster_binder(checkpoint)
                    try:
                        repository.history_coverage()
                    except Exception as exc:
                        logger.warning(
                            "WhoScored history: parent coverage pre-warm failed (%s); "
                            "workers will compute directly",
                            type(exc).__name__,
                        )
                    finally:
                        if callable(roster_binder):
                            roster_binder(None)
                _run_history_workers(args, report, count)
            else:
                _run_history_chunk(
                    args,
                    service_cls,
                    report,
                    repository,
                    checkpoint,
                    args.worker or (0, 1),
                )
    except Exception as exc:
        report["errors"].append(f"history: {exc}")
        report["error_details"].append({"scope": None, "entity": "history",
            "type": type(exc).__name__, "message": str(exc), "retryable": False})
    return _finish(report, args.output)


def _run_history_chunk(args, service_cls, report, repository, checkpoint, worker):
    from scrapers.whoscored import history, history_state
    from scrapers.whoscored.transport import (
        BROWSER_TIMEOUT_MS_ENV,
        DIRECT_BROWSER_ATTEMPTS_ENV,
        HISTORY_STATE_PATH_ENV,
        POOL_CHALLENGE_ROTATION_ENV,
        PROXY_START_OFFSET_ENV,
    )

    index, count = worker
    if index > 0 and checkpoint.degraded(now=time.time()):
        report["history"] = {"reason": "degraded", "attempted": 0}
        return

    env_updates: dict[str, Optional[str]] = {
        POOL_CHALLENGE_ROTATION_ENV: "1",
    }
    checkpoint_path = getattr(checkpoint, "path", None)
    if checkpoint_path is not None:
        env_updates[HISTORY_STATE_PATH_ENV] = str(checkpoint_path)
    if not os.environ.get(BROWSER_TIMEOUT_MS_ENV):
        env_updates[BROWSER_TIMEOUT_MS_ENV] = "45000"
    if not os.environ.get(DIRECT_BROWSER_ATTEMPTS_ENV):
        env_updates[DIRECT_BROWSER_ATTEMPTS_ENV] = "1"
    if count > 1:
        # Pool lines j with j % count == index belong to this worker only,
        # rotation included; the start line moves between runs without pinning.
        run_id = os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "")
        offset = int(hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:8], 16)
        env_updates["WHOSCORED_PROXY_WORKER"] = f"{index}/{count}"
        env_updates[PROXY_START_OFFSET_ENV] = str(offset)
        env_updates["WHOSCORED_PROXY_MEMBER"] = None

    previous_env = {k: os.environ.get(k) for k in env_updates}
    for k, val in env_updates.items():
        if val is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = val
    try:
        generation, catalog = repository.load_catalog_generation_snapshot()
        report["catalog_batch_id"] = str(generation["catalog_batch_id"])

        def consume(result):
            scope = RunnerScope.parse(result.scope)
            if not any(item["scope"] == scope.spec for item in report["scopes"]):
                report["scopes"].extend(_new_report("history", [scope])["scopes"])
            record = _scope_record(report, scope)
            _merge_result(report, result, scope_record=record)
            _record_result_state(report, record, scope, result.entity, result)
            _set_scope_status(record)
            if record["errors"]:
                raise RuntimeError("; ".join(e["message"] for e in record["errors"]))

        @contextmanager
        def scoped_service(season, **kwargs):
            with _transport_scope_environment(_scope_value(season.scope), "history"):
                with service_cls(season, **kwargs) as service:
                    yield service

        def collect_traffic(service, scope):
            runner_scope = _scope_value(scope)
            _collect_traffic(report, runner_scope, service)
            traffic = report["traffic_by_scope"].get(runner_scope.spec)
            # Cut history to one worker only on unsolved browser-level Cloudflare evidence;
            # routine direct HTTP 403s solved by FlareSolverr stay at full width (#1488).
            browser_unsolved = (
                traffic.get("browser_cloudflare_unsolved", 0)
                if isinstance(traffic, Mapping)
                else 0
            )
            if isinstance(browser_unsolved, (int, float)) and browser_unsolved > 0:
                checkpoint.trip_degraded(now=time.time())
                logger.warning("WhoScored history: unsolved browser Cloudflare challenge; one worker for %d s",
                               history_state.DEGRADED_SECONDS)

        flag = {"read_at": float("-inf"), "degraded": False}

        def owns(key):
            # run_chunk asks for every eligible scope; re-read the flag at most
            # every few seconds instead of opening SQLite per scope.
            now = time.time()
            if now - flag["read_at"] >= 5:
                flag.update(read_at=now, degraded=checkpoint.degraded(now=now))
            if flag["degraded"]:
                return index == 0
            return True

        prefer = (
            (lambda key: history_state.share(key, count) == index)
            if count > 1
            else None
        )

        include_profiles = (
            bool(getattr(args, "include_profiles", True))
            or os.environ.get("WHOSCORED_HISTORY_INCLUDE_PROFILES") == "1"
        )
        profile_kwargs = {} if include_profiles else {"include_profiles": False}
        with _sigterm_unwinds():
            report["history"] = history.run_chunk(
                catalog=catalog, repository=repository, checkpoint=checkpoint,
                service_cls=scoped_service, enabled=lambda: args.split_lanes == "true",
                current_running=history_state.current_running, consume=consume,
                collect_traffic=collect_traffic, owns=owns, prefer=prefer,
                **profile_kwargs,
            )
    finally:
        for k, prev in previous_env.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev
    pace = report["history"].get("pace")
    if pace:
        logger.log(logging.WARNING if pace["alert"] else logging.INFO, pace["text"])


@contextmanager
def _sigterm_unwinds():
    """Convert SIGTERM into SystemExit so active service contexts close sessions."""
    if (
        not hasattr(signal, "SIGTERM")
        or threading.current_thread() is not threading.main_thread()
    ):
        yield
        return
    prev = signal.getsignal(signal.SIGTERM)
    if prev in (signal.SIG_IGN, None):
        yield
        return

    def _handle_sigterm(signum: int, _frame: Any) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise SystemExit(128 + int(signum))

    signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, prev)


def _spawn_history_worker(args, index: int, count: int, output: str):
    from scrapers.whoscored.transport import (
        SUPERVISOR_RESOURCE_LEDGER_ENV,
        SUPERVISOR_SESSION_OWNER_ENV,
    )

    supervision = _HISTORY_WORKER_SUPERVISION.get()
    child_env = None
    if supervision is not None and index in supervision:
        owner, ledger_path = supervision[index]
        child_env = {
            **os.environ,
            SUPERVISOR_SESSION_OWNER_ENV: owner,
            SUPERVISOR_RESOURCE_LEDGER_ENV: ledger_path,
        }
    cmd = [
        sys.executable,
        os.path.abspath(__file__),
        "history",
        "--split-lanes",
        args.split_lanes,
        "--transport-policy",
        args.transport_policy,
    ]
    if getattr(args, "include_profiles", False):
        cmd.append("--include-profiles")
    cmd.extend(["--worker", f"{index}/{count}", "--output", output])
    return subprocess.Popen(
        cmd,
        env=child_env,
        start_new_session=True,
    )


def _history_worker_timeout_seconds() -> float:
    raw = os.environ.get("WHOSCORED_HISTORY_WORKER_TIMEOUT_SECONDS", "").strip()
    if not raw:
        return HISTORY_WORKER_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(
            "WHOSCORED_HISTORY_WORKER_TIMEOUT_SECONDS must be positive"
        ) from exc
    if value <= 0 or value != value or value == float("inf"):
        raise ValueError("WHOSCORED_HISTORY_WORKER_TIMEOUT_SECONDS must be positive")
    return value


def _wait_history_worker(process: Any, *, timeout_seconds: float) -> int:
    try:
        return int(process.wait(timeout=max(0.001, timeout_seconds)))
    except TypeError:
        return int(process.wait())


def _reap_history_workers(processes: Sequence[Any]) -> None:
    for process in processes:
        poll = getattr(process, "poll", None)
        pid = getattr(process, "pid", None)
        if callable(poll):
            if poll() is not None:
                continue
        elif pid is None:
            continue
        is_valid_pgid = (
            not isinstance(pid, bool)
            and isinstance(pid, int)
            and pid > 0
            and hasattr(os, "killpg")
        )
        if is_valid_pgid:
            try:
                os.killpg(pid, signal.SIGTERM)
            except OSError:
                pass
        else:
            terminate = getattr(process, "terminate", None)
            if callable(terminate):
                try:
                    terminate()
                except OSError:
                    pass
        try:
            process.wait(timeout=HISTORY_WORKER_TERM_GRACE_SECONDS)
        except Exception:
            pass
        if callable(poll) and poll() is not None:
            continue
        if is_valid_pgid:
            try:
                os.killpg(pid, signal.SIGKILL)
            except OSError:
                pass
        else:
            kill = getattr(process, "kill", None)
            if callable(kill):
                try:
                    kill()
                except OSError:
                    pass
        try:
            process.wait(timeout=1.0)
        except Exception:
            pass


def _history_workers_for_pool(requested: int) -> int:
    """Each worker needs its own pool lines: never more workers than lines."""
    path = os.environ.get("WHOSCORED_PROXY_FILE", "").strip()
    if requested <= 1 or not path:
        return requested
    from scrapers.utils.proxy_manager import ProxyManager

    manager = ProxyManager(rotation_strategy="random")
    manager.load_from_file_custom_format(path)
    count = max(1, min(requested, manager.total_count))
    if count < requested:
        logger.warning("WhoScored history: %d workers requested, proxy pool has %d "
                       "lines; running %d", requested, manager.total_count, count)
    return count


def _unreleased_supervised_sessions(ledger_path: Path) -> list[str]:
    try:
        raw_lines = ledger_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    owned: list[str] = []
    released: set[str] = set()
    for line in raw_lines:
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if (
            not isinstance(entry, Mapping)
            or entry.get("resource") != "flaresolverr_session"
        ):
            continue
        session_id = entry.get("session_id")
        event = entry.get("event")
        if not isinstance(session_id, str) or not session_id:
            continue
        if event == "owned" and session_id not in owned:
            owned.append(session_id)
        elif event == "released":
            released.add(session_id)
    return [sid for sid in owned if sid not in released]


def _cleanup_history_worker_sessions(owner: str, ledger_path: Path) -> None:
    try:
        unreleased = _unreleased_supervised_sessions(ledger_path)
        if not unreleased:
            return
        from scrapers.whoscored.transport import FlareSolverrClient

        flaresolverr_url = (
            os.environ.get("FLARESOLVERR_URL", "http://flaresolverr:8191").strip()
            or "http://flaresolverr:8191"
        )
        client = FlareSolverrClient(url=flaresolverr_url, default_timeout=10.0)
        try:
            try:
                client.session.post(
                    f"{client.url}/v1/whoscored/capacity-sessions/cleanup",
                    json={"owner": owner},
                    timeout=5.0,
                )
            except Exception as exc:
                logger.debug(
                    "Capacity session owner cleanup call failed (%s)",
                    type(exc).__name__,
                )
            for session_id in unreleased:
                try:
                    client.destroy_session(session_id)
                except Exception as exc:
                    logger.debug(
                        "Supervised history session destroy failed (%s)",
                        type(exc).__name__,
                    )
        finally:
            client.close()
    finally:
        ledger_path.unlink(missing_ok=True)


def _run_history_workers(args, report, count):
    """Wait for every worker; one failure never discards the others' work."""
    outputs = [f"{args.output}.worker-{index}.json" for index in range(count)]
    supervision = {
        index: (secrets.token_hex(12), f"{output}.resources.jsonl")
        for index, output in enumerate(outputs)
    }
    for index, output in enumerate(outputs):
        Path(output).unlink(missing_ok=True)
        Path(supervision[index][1]).unlink(missing_ok=True)
    # Keep each started child as soon as it exists: a later spawn failure
    # must still wait for, and merge, the workers already running.
    processes = []
    spawn_error = None
    workers = []
    deadline = time.monotonic() + _history_worker_timeout_seconds()
    prev_sigterm = None
    installed_sigterm = False
    if (
        hasattr(signal, "SIGTERM")
        and threading.current_thread() is threading.main_thread()
    ):
        def _handle_sigterm(signum: int, _frame: Any) -> None:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            raise SystemExit(128 + int(signum))

        prev_sigterm = signal.signal(signal.SIGTERM, _handle_sigterm)
        installed_sigterm = True
    try:
        token = _HISTORY_WORKER_SUPERVISION.set(supervision)
        try:
            for index, output in enumerate(outputs):
                try:
                    processes.append(_spawn_history_worker(args, index, count, output))
                except Exception as exc:
                    spawn_error = (index, exc)
                    break
        finally:
            _HISTORY_WORKER_SUPERVISION.reset(token)
        for index, (process, output) in enumerate(zip(processes, outputs)):
            remaining = max(0.001, deadline - time.monotonic())
            try:
                code = _wait_history_worker(process, timeout_seconds=remaining)
            except subprocess.TimeoutExpired:
                _reap_history_workers([process])
                owner, ledger_file = supervision[index]
                _cleanup_history_worker_sessions(owner, Path(ledger_file))
                _worker_failed(
                    report,
                    f"history worker {index} timed out waiting for completion",
                )
                workers.append({"worker": index, "reason": "timeout", "attempted": 0})
                continue
            owner, ledger_file = supervision[index]
            _cleanup_history_worker_sessions(owner, Path(ledger_file))
            try:
                child = json.loads(Path(output).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                child = None
            if not isinstance(child, dict) or child.get("command") != "history":
                _worker_failed(
                    report, f"history worker {index} exited {code} without a report"
                )
                workers.append({"worker": index, "reason": "no_report", "attempted": 0})
                continue
            # A worker that raised has no "history" part, but its error, scopes
            # and producer commits are real and stay in the pass report.
            _merge_history_worker(report, child)
            part = child.get("history")
            if not isinstance(part, dict):
                part = {"reason": "failed", "attempted": 0}
                if child.get("status") == "success":
                    _worker_failed(
                        report, f"history worker {index} report has no history"
                    )
            if code != 0 and child.get("status") == "success":
                _worker_failed(
                    report, f"history worker {index} exited {code} after a green report"
                )
            workers.append({"worker": index, **part})
    finally:
        if installed_sigterm:
            try:
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                _reap_history_workers(processes)
                for owner, ledger_file in supervision.values():
                    _cleanup_history_worker_sessions(owner, Path(ledger_file))
            finally:
                signal.signal(signal.SIGTERM, prev_sigterm)
        else:
            _reap_history_workers(processes)
            for owner, ledger_file in supervision.values():
                _cleanup_history_worker_sessions(owner, Path(ledger_file))
    if spawn_error is not None:
        index, exc = spawn_error
        _worker_failed(report, f"history worker {index} could not start: "
                               f"{type(exc).__name__}: {exc}")
        workers.append({"worker": index, "reason": "spawn_failed", "attempted": 0})
    attempted = [w.get("attempted") for w in workers]
    report["history"] = {
        "workers": workers,
        "attempted": sum(a for a in attempted if type(a) is int),
        "did_work": any(w.get("did_work") is True for w in workers),
    }
    pace = next((w["pace"] for w in workers if isinstance(w.get("pace"), dict)), None)
    if pace is not None:
        report["history"]["pace"] = pace


def _worker_failed(report, message):
    report["errors"].append(message)
    report["error_details"].append({"scope": None, "entity": "history",
        "type": "WorkerFailed", "message": message, "retryable": False})


def _merge_history_worker(report, child):
    report["scopes"].extend(child.get("scopes") or [])
    report["errors"].extend(child.get("errors") or [])
    report["error_details"].extend(child.get("error_details") or [])
    report["rows"] += int(child.get("rows") or 0)
    report["row_counts_complete"] = (report["row_counts_complete"]
                                     and child.get("row_counts_complete") is not False)
    for key in ("entities", "traffic"):
        _merge_traffic(report[key], child.get(key) or {})
    report["traffic_by_scope"].update(child.get("traffic_by_scope") or {})
    report["tables"] = sorted(set(report["tables"]) | set(child.get("tables") or []))
    for key in ("producer_commits", "producer_attempts"):
        for name, values in (child.get(key) or {}).items():
            if isinstance(values, list) and isinstance(report[key].get(name), list):
                report[key][name].extend(values)
    if child.get("source_unavailable") and not report.get("source_unavailable"):
        report["source_unavailable"] = child["source_unavailable"]
    report["catalog_batch_id"] = report["catalog_batch_id"] or child.get("catalog_batch_id")


def _new_offline_raw_store() -> Any:
    from scrapers.whoscored.raw_store import WhoScoredRawStore

    return WhoScoredRawStore.from_env(optional=False)


def _run_offline_replay(
    args: argparse.Namespace,
    scopes: list[RunnerScope],
    report: dict[str, Any],
) -> int:
    """Execute zero-transport offline replay without importing transport/service."""
    for name in _RUNNER_FORBIDDEN_AUTHORITY_ENV_NAMES:
        os.environ.pop(name, None)
    report["transport_policy"] = "offline"
    report["direct_only"] = False
    try:
        from scrapers.whoscored.offline_replay import replay_scope_offline

        with _closing_repository(_new_repository()) as repository:
            if os.environ.get("WHOSCORED_SCHEMA_READY") != "1":
                repository.ensure_schema()
                os.environ["WHOSCORED_SCHEMA_READY"] = "1"
            generation, catalog_snapshot = (
                repository.load_catalog_generation_snapshot()
            )
            selected = _select_catalog_snapshot_scopes(
                catalog_snapshot,
                [] if args.all_scopes else scopes,
                active_only=False,
            )
            non_empty_scopes: Optional[set[tuple[str, str]]] = None
            if args.all_scopes:
                finder = getattr(
                    repository, "scopes_with_persisted_match_manifests", None
                )
                if callable(finder):
                    non_empty_scopes = set(finder())
            report = _new_report("replay", [item[0] for item in selected])
            report["transport_policy"] = "offline"
            report["direct_only"] = False
            report["catalog_batch_id"] = str(generation["catalog_batch_id"])
            raw_store = _new_offline_raw_store()
            match_ids = (
                sorted({int(value) for value in args.game_id})
                if args.game_id
                else None
            )
            for scope, runtime_scope in selected:
                scope_record = _scope_record(report, scope)
                if (
                    non_empty_scopes is not None
                    and (scope.competition_id, scope.season_id)
                    not in non_empty_scopes
                ):
                    _set_scope_status(scope_record)
                    continue
                scope_record["status"] = "running"
                try:
                    domain_scope = getattr(runtime_scope, "scope", runtime_scope)
                    result = replay_scope_offline(
                        scope=domain_scope,
                        repository=repository,
                        raw_store=raw_store,
                        match_ids=match_ids,
                        limit=args.max_matches,
                        only_outdated_parser=bool(args.only_outdated_parser),
                        batch_size=int(args.replay_batch_size),
                        io_workers=int(args.replay_io_workers),
                        parse_workers=int(args.replay_parse_workers),
                        ensure_schema=False,
                    )
                    _merge_result(report, result, scope_record=scope_record)
                    _record_result_state(
                        report, scope_record, scope, "matches", result
                    )
                except Exception as exc:
                    _record_error(report, scope_record, scope, "offline_replay", exc)
                _set_scope_status(scope_record)
    except Exception as exc:
        report["errors"].append(f"offline_replay: {exc}")
        report["error_details"].append(
            {
                "scope": None,
                "entity": "offline_replay",
                "type": type(exc).__name__,
                "message": str(exc),
                "retryable": _is_retryable(exc),
            }
        )
    return _finish(report, args.output)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    _merge_json_selectors(parser, args)
    scopes = _validate_args(parser, args)
    report = _new_report(args.command, scopes)
    _bind_report_transport_identity(report, args)
    if args.weekly_gate is not None and not _weekly_gate_open(args.weekly_gate):
        logger.info(
            "WhoScored %s: weekly gate closed for run slot %s (runs for the "
            "Monday slot before %02d:00 UTC); no work this run",
            args.command,
            args.weekly_gate.isoformat(),
            WEEKLY_GATE_BEFORE_HOUR_UTC,
        )
        return _finish(report, args.output)
    if args.command == "replay" and args.offline:
        return _run_offline_replay(args, scopes, report)

    try:
        _configure_transport_environment(args)
        _bind_report_transport_identity(report, args)
        service_cls = _load_runtime()
    except Exception as exc:
        for scope in scopes:
            record = _scope_record(report, scope)
            _record_error(report, record, scope, "runtime", exc)
            _set_scope_status(record)
        if not scopes:
            report["errors"].append(f"runtime: {exc}")
            report["error_details"].append(
                {
                    "scope": None,
                    "entity": "runtime",
                    "type": type(exc).__name__,
                    "message": str(exc),
                    "retryable": _is_retryable(exc),
                }
            )
        return _finish(report, args.output)

    if args.command == "history":
        return _run_history(args, service_cls, report)

    resumed_backfill_plan: Optional[dict[str, Any]] = None
    if args.command == "backfill" and args.plan_id:
        try:
            from dags.scripts.whoscored_ops_store import WhoScoredBackfillState

            resumed_backfill_plan = WhoScoredBackfillState.from_env().load_plan(
                str(args.queue_id),
                str(args.plan_id),
            )
            _validate_cli_backfill_deadline(resumed_backfill_plan)
            scopes = [
                RunnerScope.parse(str(value))
                for value in resumed_backfill_plan["scopes"]
            ]
        except Exception as exc:
            report["errors"].append(f"backfill-resume: {exc}")
            report["error_details"].append(
                {
                    "scope": None,
                    "entity": "backfill-resume",
                    "type": type(exc).__name__,
                    "message": str(exc),
                    "retryable": False,
                }
            )
            return _finish(report, args.output)

    if args.command == "discover":
        try:
            with _closing_repository(_new_repository()) as repository:
                repository.ensure_schema()
                _run_discover(
                    service_cls,
                    repository,
                    report,
                    full_history=args.full_history,
                    as_of_date=args.as_of_date,
                )
        except _proxy_unavailable_type() as exc:
            _mark_source_unavailable(report, exc)
        except Exception as exc:
            report["errors"].append(f"discover: {exc}")
            report["error_details"].append(
                {
                    "scope": None,
                    "entity": "discover",
                    "type": type(exc).__name__,
                    "message": str(exc),
                    "retryable": _is_retryable(exc),
                }
            )
        return _finish(report, args.output)

    if args.command in {"daily", "backfill", "replay"}:
        cleanup_stack = ExitStack()
        with cleanup_stack:
            return _run_scoped_workflow(
                args=args,
                scopes=scopes,
                resumed_backfill_plan=resumed_backfill_plan,
                service_cls=service_cls,
                report=report,
                cleanup_stack=cleanup_stack,
            )

    raise AssertionError(f"unhandled WhoScored workflow command: {args.command}")


def _run_scoped_workflow(
    *,
    args: argparse.Namespace,
    scopes: list[RunnerScope],
    resumed_backfill_plan: Optional[dict[str, Any]],
    service_cls: Any,
    report: dict[str, Any],
    cleanup_stack: ExitStack,
) -> int:
    if True:
        backfill_discovery_result = None
        try:
            repository = cleanup_stack.enter_context(
                _closing_repository(_new_repository())
            )
            if os.environ.get("WHOSCORED_SCHEMA_READY") != "1":
                repository.ensure_schema()
                os.environ["WHOSCORED_SCHEMA_READY"] = "1"
            try:
                dropped = repository.drop_stale_stage_tables(max_age_hours=6)
                if dropped:
                    logger.info(
                        "Dropped %d stale WhoScored stage tables: %s",
                        len(dropped),
                        ", ".join(dropped),
                    )
            except Exception as exc:
                # Housekeeping must never fail an ingest run.
                logger.warning("WhoScored stage table cleanup failed: %s", exc)
            if args.command == "backfill" and (args.full_history or args.all_catalog):
                discovery_report = _new_report("discover", ())
                backfill_discovery_result = _run_discover(
                    service_cls,
                    repository,
                    discovery_report,
                    full_history=True,
                    as_of_date=args.as_of_date,
                )
                if getattr(backfill_discovery_result, "errors", None):
                    raise RuntimeError("; ".join(backfill_discovery_result.errors))
            if args.command == "backfill":
                catalog_batch_id: Optional[str] = None
                if resumed_backfill_plan is not None:
                    catalog_batch_id = str(
                        resumed_backfill_plan["provenance"]["catalog_batch_id"]
                    )
                elif backfill_discovery_result is not None:
                    catalog_batch_id = str(
                        backfill_discovery_result.metadata["catalog_batch_id"]
                    )
                if catalog_batch_id is None:
                    catalog_generation, catalog_snapshot = (
                        repository.load_catalog_generation_snapshot()
                    )
                else:
                    catalog_generation, catalog_snapshot = (
                        repository.load_catalog_generation_snapshot(
                            batch_id=catalog_batch_id
                        )
                    )
                selected = _select_catalog_snapshot_scopes(
                    catalog_snapshot,
                    scopes,
                    active_only=False,
                )
            elif args.command == "daily" and args.catalog_batch_id:
                catalog_generation, catalog_snapshot = (
                    repository.load_catalog_generation_snapshot(
                        batch_id=str(args.catalog_batch_id)
                    )
                )
                selected = (
                    _select_catalog_snapshot_scopes(
                        catalog_snapshot,
                        scopes,
                        active_only=True,
                    )
                    if scopes
                    else _select_denominator_scopes(catalog_snapshot)
                )
            else:
                catalog_generation, catalog_snapshot = (
                    repository.load_catalog_generation_snapshot()
                )
                selected = (
                    _select_denominator_scopes(catalog_snapshot)
                    if args.command == "daily" and not scopes
                    else _select_catalog_snapshot_scopes(
                        catalog_snapshot,
                        scopes,
                        active_only=(args.command == "daily"),
                    )
                )
        except Exception as exc:
            if scopes:
                for scope in scopes:
                    record = _scope_record(report, scope)
                    _record_error(report, record, scope, "scope", exc)
                    _set_scope_status(record)
            else:
                report["errors"].append(f"catalog: {exc}")
                report["error_details"].append(
                    {
                        "scope": None,
                        "entity": "catalog",
                        "type": type(exc).__name__,
                        "message": str(exc),
                        "retryable": _is_retryable(exc),
                    }
                )
            return _finish(report, args.output)

        if args.command == "daily" and args.daily_part == "stages":
            selected = _active_scopes_first(selected, catalog_snapshot)
        report = _new_report(args.command, [item[0] for item in selected])
        if args.command == "daily" and args.split_lanes == "true":
            report["match_lane"] = "current"
        # #1601: the catalog's activity lets the schedule freshness rule
        # tell a finished season (not re-read daily) from a stale one.
        for record, (_, catalog_season) in zip(report["scopes"], selected):
            record["is_active"] = getattr(catalog_season, "is_active", None)
        _bind_report_transport_identity(report, args)
        if report["catalog_batch_id"] is None:
            report["catalog_batch_id"] = str(catalog_generation["catalog_batch_id"])
        if backfill_discovery_result is not None:
            _merge_unscoped_result(report, backfill_discovery_result)
        logger.info(
            "Starting WhoScored workflow: command=%s scopes=%s",
            args.command,
            [scope.spec for scope, _ in selected],
        )

        if args.command == "daily":
            if args.daily_part == "profiles":
                from scrapers.whoscored.transport import (
                    HISTORY_STATE_PATH_ENV,
                    POOL_CHALLENGE_ROTATION_ENV,
                )

                profile_selected = (
                    _select_catalog_snapshot_scopes(
                        catalog_snapshot,
                        scopes,
                        active_only=False,
                    )
                    if not scopes
                    else selected
                ) or selected
                candidate_scopes = tuple(
                    getattr(runtime_scope, "scope", runtime_scope)
                    for _wire_scope, runtime_scope in profile_selected
                )
                profile_player_ids = tuple(
                    sorted(
                        {
                            pid
                            for pid in repository.list_profile_candidates(
                                scopes=candidate_scopes,
                                limit=int(args.profiles_limit),
                                once=False,
                            )
                            if type(pid) is int and pid > 0
                        }
                    )
                )
                report["profile_candidates"] = {
                    "schema_version": 1,
                    "count": len(profile_player_ids),
                    "limit": int(args.profiles_limit),
                    "attempted": 0,
                }
                if not profile_player_ids:
                    for scope, _ in selected:
                        _set_scope_status(_scope_record(report, scope))
                    return _finish(report, args.output)
                previous_rotation = os.environ.get(POOL_CHALLENGE_ROTATION_ENV)
                previous_history_state = os.environ.get(HISTORY_STATE_PATH_ENV)
                os.environ[POOL_CHALLENGE_ROTATION_ENV] = "1"
                if (
                    previous_history_state is None
                    and os.path.isdir(os.path.dirname(HISTORY_STATE_PATH))
                ):
                    os.environ[HISTORY_STATE_PATH_ENV] = HISTORY_STATE_PATH
                try:
                    _run_global_profiles(
                        service_cls=service_cls,
                        selected=selected,
                        catalog=catalog_snapshot,
                        repository=repository,
                        report=report,
                        args=args,
                        player_ids=profile_player_ids,
                        candidate_scopes=candidate_scopes,
                        probe_egress=True,
                    )
                finally:
                    if previous_rotation is None:
                        os.environ.pop(POOL_CHALLENGE_ROTATION_ENV, None)
                    else:
                        os.environ[POOL_CHALLENGE_ROTATION_ENV] = previous_rotation
                    if previous_history_state is None:
                        os.environ.pop(HISTORY_STATE_PATH_ENV, None)
                    else:
                        os.environ[HISTORY_STATE_PATH_ENV] = previous_history_state
                return _finish(report, args.output)

            profile_player_ids: tuple[int, ...] = ()
            if not args.skip_profiles:
                try:
                    profile_player_ids = _freeze_daily_profile_candidates(
                        repository=repository,
                        selected=selected,
                        expected_count=int(args.expected_profile_candidate_count),
                        expected_sha256=str(args.expected_profile_candidate_sha256),
                    )
                except Exception as exc:
                    owner = selected[0][0]
                    owner_record = _scope_record(report, owner)
                    _record_error(
                        report,
                        owner_record,
                        owner,
                        "profile-candidate-preflight",
                        exc,
                    )
                    _set_scope_status(owner_record)
                    for delegated, _runtime in selected[1:]:
                        record = _scope_record(report, delegated)
                        record["status"] = owner_record["status"]
                        record["delegated_to"] = owner.spec
                    return _finish(report, args.output)
                report["profile_candidates"] = {
                    "schema_version": 1,
                    "count": len(profile_player_ids),
                    "payload_sha256": str(args.expected_profile_candidate_sha256),
                    "attempted": None,
                }
            if not args.profiles_only:
                # #2473: the daily lane alone asks the transport to leave a pool
                # member that did not solve a Cloudflare challenge. History and
                # replay keep their member.
                from scrapers.whoscored.transport import (
                    HISTORY_STATE_PATH_ENV,
                    POOL_CHALLENGE_ROTATION_ENV,
                )

                previous_rotation = os.environ.get(POOL_CHALLENGE_ROTATION_ENV)
                previous_history_state = os.environ.get(HISTORY_STATE_PATH_ENV)
                os.environ[POOL_CHALLENGE_ROTATION_ENV] = "1"
                if (
                    previous_history_state is None
                    and os.path.isdir(os.path.dirname(HISTORY_STATE_PATH))
                ):
                    os.environ[HISTORY_STATE_PATH_ENV] = HISTORY_STATE_PATH
                frozen_scopes: set[str] = set()
                if (
                    not scopes
                    and not getattr(args, "include_frozen", False)
                    and os.environ.get("WHOSCORED_INCLUDE_FROZEN_SCOPES") != "1"
                ):
                    ready_fn = getattr(repository, "frozen_daily_scopes_ready", None)
                    if callable(ready_fn):
                        try:
                            frozen_scopes = set(
                                ready_fn(
                                    [season for _, season in selected],
                                    daily_part=args.daily_part,
                                    split_lanes=(args.split_lanes == "true"),
                                    as_of=args.as_of_date,
                                )
                            )
                        except Exception as exc:
                            logger.warning(
                                "Could not evaluate frozen daily WhoScored scopes: %s",
                                exc,
                            )
                            frozen_scopes = set()
                        if frozen_scopes:
                            logger.info(
                                "Skipping %d verified frozen inactive WhoScored scopes",
                                len(frozen_scopes),
                            )
                try:
                    _run_service_operations(
                        service_cls=service_cls,
                        selected=selected,
                        catalog=catalog_snapshot,
                        repository=repository,
                        report=report,
                        args=args,
                        operations=_operations("daily", args.daily_part),
                        frozen_scopes=frozen_scopes,
                    )
                finally:
                    if previous_rotation is None:
                        os.environ.pop(POOL_CHALLENGE_ROTATION_ENV, None)
                    else:
                        os.environ[POOL_CHALLENGE_ROTATION_ENV] = previous_rotation
                    if previous_history_state is None:
                        os.environ.pop(HISTORY_STATE_PATH_ENV, None)
                    else:
                        os.environ[HISTORY_STATE_PATH_ENV] = previous_history_state
            if not args.skip_profiles and not report["error_details"]:
                _run_global_profiles(
                    service_cls=service_cls,
                    selected=selected,
                    catalog=catalog_snapshot,
                    repository=repository,
                    report=report,
                    args=args,
                    player_ids=profile_player_ids,
                )
            return _finish(report, args.output)

        if args.command == "replay":
            args._match_ids = sorted({int(value) for value in args.game_id})
            args._force_replay = True
            args.max_matches = None
            _run_service_operations(
                service_cls=service_cls,
                selected=selected,
                catalog=catalog_snapshot,
                repository=repository,
                report=report,
                args=args,
                operations=("matches",),
            )
            return _finish(report, args.output)

        _selector_hash, default_queue_id = _selector_identity(
            [item[0] for item in selected],
            args.game_id,
            args.all_catalog,
            args.date_from,
            args.date_to,
        )
        queue_id = args.queue_id or default_queue_id
        if not _SAFE_QUEUE_ID.fullmatch(queue_id):
            owner = selected[0][0]
            record = _scope_record(report, owner)
            _record_error(
                report,
                record,
                owner,
                "backfill",
                ValueError(f"unsafe queue id {queue_id!r}"),
            )
            _set_scope_status(record)
            return _finish(report, args.output)
        try:
            from dags.scripts.run_whoscored_backfill_item import _run_work_item
            from dags.scripts.whoscored_ops_store import WhoScoredBackfillState

            state = WhoScoredBackfillState.from_env()
            if resumed_backfill_plan is not None:
                plan = resumed_backfill_plan
            else:
                selector = {
                    "requested_scopes": sorted(scope.spec for scope in scopes),
                    "game_ids": sorted({int(value) for value in args.game_id}),
                    "all_catalog": bool(args.all_catalog),
                    "date_from": (
                        args.date_from.isoformat() if args.date_from else None
                    ),
                    "date_to": args.date_to.isoformat() if args.date_to else None,
                    "full_history_catalog": bool(args.full_history or args.all_catalog),
                }
                catalog_scopes = [
                    scope.spec
                    for scope, _runtime in _select_catalog_snapshot_scopes(
                        catalog_snapshot,
                        [],
                        active_only=False,
                    )
                ]
                started_at = datetime_lib.datetime.now(datetime_lib.timezone.utc)
                catalog_discovery_mode = str(
                    catalog_generation.get("catalog_discovery_mode") or ""
                )
                requires_full_history = bool(args.full_history or args.all_catalog)
                if requires_full_history and catalog_discovery_mode != "full_history":
                    raise ValueError(
                        "full-history catalog generation has no exact manifest proof"
                    )
                provenance = {
                    **catalog_generation,
                    "full_history_discovery": (
                        catalog_discovery_mode == "full_history"
                    ),
                    "catalog_eligible_scope_count": len(catalog_scopes),
                    "catalog_eligible_scopes_sha256": hashlib.sha256(
                        ("\n".join(sorted(catalog_scopes)) + "\n").encode("utf-8")
                    ).hexdigest(),
                    "backfill_started_at": started_at.isoformat(),
                    "backfill_deadline_at": (
                        started_at + datetime_lib.timedelta(days=30)
                    ).isoformat(),
                }
                plan = state.create_plan(
                    queue_id=queue_id,
                    selector=selector,
                    scopes=[scope.spec for scope, _runtime in selected],
                    provenance=provenance,
                    schedule_stage_ids={
                        scope.spec: sorted(
                            {
                                int(stage_id)
                                for stage_id in getattr(runtime, "stage_ids", ())
                            }
                        )
                        for scope, runtime in selected
                    },
                )
            _validate_cli_backfill_deadline(plan)
            plan_id = str(plan["plan_id"])
            work_count = 0
            output_dir = Path(args.output).parent
            while work_count < int(args.max_work_items):
                batch_id = f"cli-{report['run_id']}-{work_count:06d}"
                batch = state.create_batch(
                    queue_id,
                    plan_id,
                    batch_id=batch_id,
                    limit=min(100, int(args.max_work_items) - work_count),
                    request_unit_limit=10000,
                )
                pending = batch["work_items"]
                if not pending:
                    break
                failed = False
                for item in pending:
                    child_output = output_dir / f"backfill_{item['work_id']}.json"
                    rc = _run_work_item(
                        state=state,
                        queue_id=queue_id,
                        plan_id=plan_id,
                        item=item,
                        output=str(child_output),
                    )
                    work_count += 1
                    try:
                        with child_output.open("r", encoding="utf-8") as handle:
                            child = json.load(handle)
                    except (OSError, ValueError):
                        child = {}
                    report["rows"] += int(child.get("rows") or 0)
                    for entity, metadata in (child.get("entities") or {}).items():
                        if not isinstance(metadata, Mapping):
                            continue
                        target = report["entities"].setdefault(entity, {})
                        target["rows_written"] = int(
                            target.get("rows_written") or 0
                        ) + int(metadata.get("rows_written") or 0)
                        for key in ("table", "counts_complete"):
                            if key in metadata:
                                target[key] = metadata[key]
                    report["tables"] = sorted(
                        {*report["tables"], *(child.get("tables") or [])}
                    )
                    report["tables_by_entity"].update(
                        child.get("tables_by_entity") or {}
                    )
                    _merge_producer_commits(
                        report,
                        child.get("producer_commits"),
                        report_projection=True,
                    )
                    _merge_producer_attempts(
                        report,
                        child.get("producer_attempts"),
                        report_projection=True,
                    )
                    child_traffic = child.get("traffic")
                    if isinstance(child_traffic, Mapping):
                        _merge_traffic(report["traffic"], child_traffic)
                    if rc:
                        owner = RunnerScope.parse(str(item["scope"]))
                        record = _scope_record(report, owner)
                        error: BaseException = RuntimeError(
                            f"work item {item['work_id']} failed with exit code {rc}"
                        )
                        if rc == 2:
                            error = RetryableWork(str(error))
                        _record_error(report, record, owner, str(item["kind"]), error)
                        _set_scope_status(record)
                        failed = True
                        break
                if failed:
                    break
                batch_progress = state.advance_batch(
                    queue_id,
                    plan_id,
                    batch_id=batch_id,
                )
                if batch_progress["status"] == "complete":
                    break
            report["queue"] = {
                **state.checkpoint_progress(queue_id, plan_id),
                "processed_work_items": work_count,
            }
            for scope, _runtime in selected:
                record = _scope_record(report, scope)
                if record["status"] == "pending":
                    record["status"] = "success"
            if report["queue"]["status"] != "complete" and not report["error_details"]:
                owner = selected[0][0]
                record = _scope_record(report, owner)
                _record_error(
                    report,
                    record,
                    owner,
                    "backfill",
                    RetryableWork(
                        "bounded backfill batch is incomplete; resume with "
                        f"--queue-id {queue_id} --plan-id {plan_id}"
                    ),
                )
                _set_scope_status(record)
        except Exception as exc:
            if not report["error_details"]:
                owner = selected[0][0]
                record = _scope_record(report, owner)
                _record_error(report, record, owner, "backfill", exc)
                _set_scope_status(record)
        return _finish(report, args.output)


if __name__ == "__main__":
    sys.exit(main())
