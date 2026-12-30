"""Bounded Zero-Trino raw-first capture for Transfermarkt achievements via PyIceberg."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
import json
import os
import re
import time
from typing import Any

from dags.utils.transfermarkt_achievement_dq import run_achievement_dq
from dags.utils.transfermarkt_achievements import (
    DEFAULT_POLICY_PATH,
    capture_and_write_achievement_recipient,
    validate_achievement_write_policy,
)
from dags.utils.transfermarkt_approval import load_standing_policy
from scrapers.base.atomic_state import atomic_write_json
from scrapers.transfermarkt.achievement_state import AchievementState
from scrapers.transfermarkt.achievements import (
    AchievementRecipient,
    AchievementUniverse,
)
from scrapers.transfermarkt.models import SharedTrafficLedger
from scrapers.transfermarkt.writer import is_missing_iceberg_table_error

DEFAULT_STATE = "/opt/airflow/logs/transfermarkt-achievements/state.sqlite3"
DEFAULT_REPORT = "/opt/airflow/logs/transfermarkt-achievements/last-report.json"
DEFAULT_RECIPIENT_TYPES = ("club", "coach")
MONTHLY_SECONDS = 30 * 86400
_SLUG_RE = re.compile(r"[a-zA-Z0-9]+(?:-[a-zA-Z0-9]+)*")
_COACH_URL_RE = re.compile(r"/([A-Za-z0-9-]+)/profil/trainer/([1-9][0-9]*)")


def _positive_ids_from(py_writer: Any, table: str, column: str) -> set[str]:
    try:
        arrow = py_writer.scan_keys("bronze", table, (column,))
    except Exception as exc:
        if is_missing_iceberg_table_error(exc):
            return set()
        raise
    ids: set[str] = set()
    for raw in arrow[column].to_pylist():
        text = str(raw or "").strip()
        if text.isdecimal() and text.lstrip("0"):
            ids.add(text.lstrip("0"))
    return ids


def _canonical_coaches(py_writer: Any) -> dict[str, str]:
    best: dict[str, tuple[str, str]] = {}
    try:
        stints = py_writer.scan_keys(
            "bronze", "transfermarkt_coach_stints", ("coach_id", "coach_slug", "observed_at"),
        ).to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        stints = []
    for row in stints:
        cid = str(row.get("coach_id") or "").strip()
        slug = str(row.get("coach_slug") or "").strip()
        if not cid.isdecimal() or not cid.lstrip("0") or not _SLUG_RE.fullmatch(slug):
            continue
        cid = cid.lstrip("0")
        rank = (str(row.get("observed_at") or ""), slug)
        prev = best.get(cid)
        if prev is None or rank > prev:
            best[cid] = rank

    coaches = {cid: entry[1] for cid, entry in best.items()}
    try:
        profiles = py_writer.scan_keys(
            "bronze", "transfermarkt_coach_profiles", ("coach_id", "source_url"),
        ).to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        profiles = []
    for row in profiles:
        cid = str(row.get("coach_id") or "").strip().lstrip("0")
        if not cid or not cid.isdecimal() or cid in coaches:
            continue
        match = _COACH_URL_RE.search(str(row.get("source_url") or ""))
        if match and match.group(2).lstrip("0") == cid and _SLUG_RE.fullmatch(match.group(1)):
            coaches[cid] = match.group(1)
    return coaches


def load_achievement_universe(
    py_writer: Any,
    *,
    universe_version: str,
    recipient_types: Sequence[str] = DEFAULT_RECIPIENT_TYPES,
) -> AchievementUniverse:
    """Discover achievement recipients directly from Bronze via PyIceberg (0 Trino)."""
    wanted = {str(kind).strip().lower() for kind in recipient_types if str(kind).strip()}
    if not wanted or wanted - {"player", "club", "coach"}:
        raise ValueError(f"unsupported recipient_types: {sorted(wanted)}")

    recipients: list[AchievementRecipient] = []
    if "club" in wanted:
        club_ids = (
            _positive_ids_from(py_writer, "transfermarkt_club_profile_observations", "club_id")
            | _positive_ids_from(py_writer, "transfermarkt_squad_memberships", "club_id")
            | _positive_ids_from(py_writer, "transfermarkt_coach_stints", "club_id")
        )
        recipients.extend(AchievementRecipient("club", cid, None) for cid in sorted(club_ids, key=int))
    if "coach" in wanted:
        coaches = _canonical_coaches(py_writer)
        recipients.extend(
            AchievementRecipient("coach", cid, coaches[cid]) for cid in sorted(coaches, key=int)
        )
    if "player" in wanted:
        player_ids = (
            _positive_ids_from(py_writer, "transfermarkt_squad_memberships", "player_id")
            | _positive_ids_from(py_writer, "transfermarkt_player_attribute_observations", "player_id")
        )
        recipients.extend(AchievementRecipient("player", pid, None) for pid in sorted(player_ids, key=int))
    return AchievementUniverse(universe_version, tuple(recipients))


def post_season_proof(py_writer: Any, *, today: datetime) -> str | None:
    """Return latest completed-season proof directly via PyIceberg (0 Trino)."""
    try:
        closes = py_writer.scan_keys(
            "ops",
            "transfermarkt_season_close_v1",
            ("scope_id", "registry_snapshot_id", "completed_at", "status"),
            scope_filter={"status": "complete"},
        ).to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        closes = []
    if closes:
        latest = max(closes, key=lambda r: str(r.get("completed_at") or ""))
        return json.dumps(
            {
                "kind": "season_close",
                "scope_id": latest.get("scope_id"),
                "registry_snapshot_id": latest.get("registry_snapshot_id"),
                "completed_at": str(latest.get("completed_at")),
            },
            sort_keys=True,
            separators=(",", ":"),
        )

    try:
        state_rows = py_writer.scan_keys(
            "ops",
            "transfermarkt_registry_state_v2",
            ("state_key", "status", "unknown_active_count", "registry_snapshot_id"),
            scope_filter={"state_key": "canonical", "status": "promoted"},
        ).to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        return None
    if len(state_rows) != 1 or int(state_rows[0].get("unknown_active_count") or 0) != 0:
        return None
    promoted_snapshot_id = str(state_rows[0].get("registry_snapshot_id") or "")
    if not promoted_snapshot_id:
        return None

    try:
        raw_editions = py_writer.scan_keys(
            "bronze",
            "transfermarkt_competition_editions",
            ("competition_id", "edition_id", "registry_snapshot_id", "current", "end_date"),
            scope_filter={"registry_snapshot_id": promoted_snapshot_id},
        ).to_pylist()
    except Exception as exc:
        if not is_missing_iceberg_table_error(exc):
            raise
        raw_editions = []
    deduped: dict[tuple[str, str], dict[str, Any]] = {}
    for row in raw_editions:
        key = (str(row.get("competition_id") or ""), str(row.get("edition_id") or ""))
        if not all(key):
            continue
        prev = deduped.get(key)
        if prev is None or (
            str(row.get("end_date") or ""),
            bool(row.get("current")),
        ) > (
            str(prev.get("end_date") or ""),
            bool(prev.get("current")),
        ):
            deduped[key] = row
    editions = list(deduped.values())
    current_comps = {
        str(r["competition_id"]) for r in editions if bool(r.get("current"))
    }
    today_str = today.date().isoformat()
    candidates = [
        r for r in editions
        if not bool(r.get("current"))
        and r.get("end_date") is not None
        and str(r.get("end_date"))[:10] <= today_str
        and str(r.get("competition_id")) in current_comps
    ]
    if not candidates:
        return None
    best = max(
        candidates,
        key=lambda r: (
            str(r.get("end_date"))[:10],
            str(r.get("competition_id") or ""),
            str(r.get("edition_id") or ""),
        ),
    )
    return json.dumps(
        {
            "kind": "completed_edition",
            "competition_id": best.get("competition_id"),
            "edition_id": best.get("edition_id"),
            "registry_snapshot_id": best.get("registry_snapshot_id"),
            "end_date": str(best.get("end_date")),
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _active_universe(state: AchievementState) -> AchievementUniverse | None:
    active = state.active_assessment()
    return state.universe(active["manifest_id"]) if active else None


def run_achievement_portion(
    client: Any,
    py_writer: Any,
    state: AchievementState,
    universe: AchievementUniverse,
    *,
    run_id: str,
    now: datetime,
    max_recipients: int,
    post_season_proof_value: str | None = None,
    deadline_monotonic: float | None = None,
    recipient_writer=capture_and_write_achievement_recipient,
    dq_runner=run_achievement_dq,
) -> dict[str, Any]:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("portion clock must be timezone-aware")
    now = now.astimezone(timezone.utc)
    active = _active_universe(state)
    if active is not None:
        universe = active
        assessment = state.assessment(active.assessment_manifest_id)
        post_season_proof_value = assessment["post_season_proof"]
    else:
        latest = state.connection.execute(
            "SELECT manifest_id, created_at, post_season_proof FROM assessments ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
        monthly_due = latest is None or (
            now - datetime.fromisoformat(latest[1]).astimezone(timezone.utc)
        ).total_seconds() >= MONTHLY_SECONDS
        post_season_due = (
            latest is not None
            and post_season_proof_value is not None
            and post_season_proof_value != latest[2]
        )
        if not monthly_due and not post_season_due:
            return {
                "status": "no_op",
                "assessment_manifest_id": latest[0],
                "processed": 0,
                "dq": dq_runner(py_writer, state.universe(latest[0]), state, evaluated_at=now),
            }
        state.start_assessment(universe, created_at=now, post_season_proof=post_season_proof_value)

    manifest = universe.assessment_manifest_id
    recipients = state.due_recipients(manifest, limit=max_recipients)
    processed = 0
    errors = 0
    for recipient in recipients:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            break
        try:
            receipt = recipient_writer(
                client,
                py_writer,
                recipient,
                run_id=run_id,
                universe_version=universe.universe_version,
            )
            state.mark_success(
                manifest,
                recipient,
                {"source_capture_id": receipt["source_capture_id"], "status": receipt["status"]},
                receipt,
                now,
            )
            processed += 1
        except Exception as exc:
            reason = getattr(exc, "reason", None) or str(exc) or type(exc).__name__
            state.mark_error(manifest, recipient, str(reason), now)
            errors += 1
    dq = dq_runner(py_writer, universe, state, evaluated_at=now)
    return {
        "status": "complete" if state.assessment(manifest)["completed_at"] else "in_progress",
        "assessment_manifest_id": manifest,
        "universe_version": universe.universe_version,
        "post_season_proof": post_season_proof_value,
        "selected": len(recipients),
        "processed": processed,
        "errors": errors,
        "remaining": len(state.due_recipients(manifest, limit=max_recipients + 1)),
        "dq": dq,
    }


def _require_metered_proxy_environment(environment: Any) -> None:
    if str(environment.get("TM_REQUIRE_METERED_PROXY", "")).strip().lower() not in {
        "1", "true", "yes", "on",
    }:
        raise ValueError("achievements require TM_REQUIRE_METERED_PROXY=true")
    if not str(environment.get("TM_PROXY_CONTROL_URL", "")).strip():
        raise ValueError("achievements require a metered proxy control URL")


def _resolve_run_id(environ, now: datetime) -> str:
    for key in ("TM_RUN_ID", "AIRFLOW_CTX_DAG_RUN_ID"):
        raw = str(environ.get(key) or "").strip()
        if raw and "{{" not in raw and "}}" not in raw:
            return raw
    return f"tm-achievements-{now.isoformat()}"


def _recipient_types_from_env() -> tuple[str, ...]:
    raw = os.environ.get("TM_ACHIEVEMENT_RECIPIENT_TYPES", "").strip()
    if not raw:
        return DEFAULT_RECIPIENT_TYPES
    items = tuple(tok.strip().lower() for tok in raw.split(",") if tok.strip())
    return items or DEFAULT_RECIPIENT_TYPES


def main() -> None:
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.transfermarkt.client import ProxyFilterLeaseProvider, TransfermarktHttpClient
    from scrapers.transfermarkt.raw_store import RawResponseStore
    from scrapers.utils.rate_limiter import RateLimiter

    _require_metered_proxy_environment(os.environ)
    now = datetime.now(timezone.utc)
    run_id = _resolve_run_id(os.environ, now)
    policy = load_standing_policy(os.environ.get("TM_ACHIEVEMENTS_POLICY_PATH", DEFAULT_POLICY_PATH))
    validate_achievement_write_policy(policy, now=now)

    py_writer = PyIcebergBronzeWriter()
    version = os.environ.get("TM_ACHIEVEMENT_UNIVERSE_VERSION") or "daily:" + now.date().isoformat()
    universe = load_achievement_universe(
        py_writer,
        universe_version=version,
        recipient_types=_recipient_types_from_env(),
    )
    proof = post_season_proof(py_writer, today=now)

    ledger = SharedTrafficLedger(
        hard_provider_bytes=policy.paid_proxy.byte_cap_bytes,
        soft_provider_bytes=policy.paid_proxy.byte_cap_bytes * 3 // 4,
        retry_limit=policy.paid_proxy.retry_limit,
    )
    started = time.monotonic()
    deadline = started + int(os.environ.get("TM_ACHIEVEMENT_PORTION_SECONDS", "2700"))
    web_rpm = int(os.environ.get("TM_DAILY_REFRESH_WEB_RPM", "11"))
    client = TransfermarktHttpClient(
        lease_provider=ProxyFilterLeaseProvider(os.environ["TM_PROXY_CONTROL_URL"]),
        traffic_ledger=ledger,
        raw_store=RawResponseStore.from_env(),
        require_raw_store=True,
        rate_limiter=RateLimiter(max_requests=web_rpm, window_seconds=60, burst_size=3),
        lease_metadata={
            "dag_id": "dag_ingest_transfermarkt_achievements",
            "run_id": run_id,
            "task_id": "run_achievement_portion",
            "scope": "achievements",
        },
        lease_ttl_seconds=3600,
        timeout_seconds=30,
        request_deadline_monotonic=deadline,
    )
    client.begin_request_scope(request_attempt_budget=policy.paid_proxy.request_limit)
    try:
        with AchievementState(os.environ.get("TM_ACHIEVEMENT_STATE", DEFAULT_STATE)) as state:
            report = run_achievement_portion(
                client,
                py_writer,
                state,
                universe,
                run_id=run_id,
                now=now,
                max_recipients=min(
                    int(os.environ.get("TM_ACHIEVEMENT_MAX_RECIPIENTS", "180")),
                    policy.paid_proxy.request_limit,
                ),
                post_season_proof_value=proof,
                deadline_monotonic=deadline,
            )
    finally:
        client.close()
    atomic_write_json(os.environ.get("TM_ACHIEVEMENT_REPORT", DEFAULT_REPORT), report)
    print(json.dumps(report, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
