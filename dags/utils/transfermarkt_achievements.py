"""Zero-Trino PyIceberg achievement writer backed by CoreScopePlan and core receipts."""
from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any

from dags.utils.transfermarkt_approval import load_standing_policy
from scrapers.transfermarkt import core
from scrapers.transfermarkt.achievements import (
    AchievementObservationError,
    AchievementRecipient,
)
from scrapers.transfermarkt.orchestrator import (
    AchievementHolderTarget,
    CoreRun,
    CoreScopePlan,
)

ACHIEVEMENT_TABLE = "iceberg.bronze.transfermarkt_achievement_observations"
ACHIEVEMENT_RECEIPTS_TABLE = "iceberg.ops.transfermarkt_core_receipts_v1"
ACHIEVEMENT_DAG_ID = "dag_ingest_transfermarkt_achievements"
ACHIEVEMENT_BYTE_CAP_BYTES = 16 * 1024 * 1024
ACHIEVEMENT_REQUEST_LIMIT = 180
ACHIEVEMENT_RETRY_LIMIT = 360
DEFAULT_POLICY_PATH = "/opt/airflow/dags/configs/transfermarkt/achievements_standing_approval_policy.json"


def validate_achievement_write_policy(policy, *, now: datetime | None = None) -> None:
    if policy.dag_id != ACHIEVEMENT_DAG_ID:
        raise AchievementObservationError("achievement policy has the wrong DAG identity")
    expected_tables = {ACHIEVEMENT_TABLE, ACHIEVEMENT_RECEIPTS_TABLE}
    if set(policy.allowed_write_tables) != expected_tables:
        raise AchievementObservationError(
            "achievement policy must authorize exactly the canonical achievement tables"
        )
    paid = policy.paid_proxy
    if (
        paid.byte_cap_bytes != ACHIEVEMENT_BYTE_CAP_BYTES
        or paid.request_limit != ACHIEVEMENT_REQUEST_LIMIT
        or paid.retry_limit != ACHIEVEMENT_RETRY_LIMIT
        or paid.concurrency != 1
    ):
        raise AchievementObservationError(
            "achievement policy paid_proxy caps differ from the bounded contract"
        )
    policy.assert_not_expired(now or datetime.now(timezone.utc))


def capture_and_write_achievement_recipient(
    client: Any,
    py_writer: Any,
    recipient: AchievementRecipient,
    *,
    run_id: str,
    universe_version: str,
    raw_loader: Any = None,
    policy_path: str | None = None,
    extracted_at: str | None = None,
) -> dict[str, Any]:
    """Fetch, parse, and commit one recipient's achievements via PyIceberg (0 Trino)."""
    resolved_policy_path = policy_path or os.environ.get("TM_ACHIEVEMENTS_POLICY_PATH", DEFAULT_POLICY_PATH)
    validate_achievement_write_policy(load_standing_policy(resolved_policy_path))

    plan = CoreScopePlan(
        league="INT",
        season="2627",
        scope_id=f"achievement:{recipient.recipient_type}:{recipient.recipient_id}",
        cycle_id=str(run_id),
        edition_id="2026",
        edition_inferred=True,
        achievement_holders=(
            AchievementHolderTarget(
                recipient_type=recipient.recipient_type,
                recipient_id=recipient.recipient_id,
                slug=recipient.slug or "",
            ),
        ),
    )
    loader = raw_loader
    if loader is None:
        raw_store = getattr(client, "_raw_store", None)
        if raw_store is not None:
            loader = raw_store.load_capture

    runner = CoreRun(
        client.fetch,
        raw_loader=loader,
        universe_version=universe_version,
        extracted_at=extracted_at,
    )
    report = runner.run(plan, writer=py_writer)
    if len(report.outcomes) != 1:
        raise AchievementObservationError("achievement run must return exactly one outcome")
    outcome = report.outcomes[0]
    status = outcome.get("status")
    if status not in core.CONCLUSIVE_CORE_STATUSES:
        reason = outcome.get("status_reason") or status or "inconclusive"
        raise AchievementObservationError(f"achievement_capture_failed:{reason}")
    if report.dq.get("passed") is not True:
        raise AchievementObservationError("achievement_core_dq_failed")
    receipt = report.receipt
    if not isinstance(receipt, dict) or receipt.get("verified") is not True or receipt.get("receipt_readback") is not True:
        raise AchievementObservationError("achievement_receipt_unverified")
    receipt_ids = receipt.get("receipt_ids") or ()
    if not receipt_ids:
        raise AchievementObservationError("achievement_receipt_id_missing")

    return {
        "verified": True,
        "receipt_readback": True,
        "receipt_id": str(receipt_ids[0]),
        "source_capture_id": outcome.get("source_capture_id"),
        "status": status,
        "row_count": int(outcome.get("rows") or 0),
        "plan_sha256": receipt.get("plan_sha256"),
        "committed_batch": receipt.get("committed_batch"),
        "report": report,
    }


__all__ = [
    "ACHIEVEMENT_BYTE_CAP_BYTES",
    "ACHIEVEMENT_DAG_ID",
    "ACHIEVEMENT_RECEIPTS_TABLE",
    "ACHIEVEMENT_REQUEST_LIMIT",
    "ACHIEVEMENT_RETRY_LIMIT",
    "ACHIEVEMENT_TABLE",
    "DEFAULT_POLICY_PATH",
    "capture_and_write_achievement_recipient",
    "validate_achievement_write_policy",
]
