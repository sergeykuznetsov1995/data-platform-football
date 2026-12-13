"""Fail-closed backup and restore-drill health evaluator for status_page / morning_report.

Guarantees that single-disk local backups without offsite replication
(offsite_sync.status != 'ok') surface as 'warn' (YELLOW), never 'ok' (GREEN).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping


REQUIRED_BACKUP_SECTIONS = (
    "pg_main",
    "key_backup",
    "pg_isolated",
    "seaweedfs_filer",
    "iceberg_metadata",
    "configs",
)

REQUIRED_DRILL_CHECKS = (
    "manifest_and_key",
    "pg_restore",
    "lakekeeper_boot",
    "iceberg_readback",
    "filer_unpack",
)


def _parse_iso_utc(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def evaluate_platform_backup_health(
    payload: Mapping[str, Any] | None,
    *,
    now_utc: datetime | None = None,
    max_age_hours: float = 30.0,
) -> dict[str, Any]:
    """Return {'level': 'ok'|'warn'|'crit', 'reasons': [...], 'offsite_status': ...}."""
    now = now_utc or datetime.now(timezone.utc)
    if not isinstance(payload, Mapping):
        return {
            "level": "crit",
            "reasons": ["missing_backup_status"],
            "offsite_status": "unknown",
        }

    reasons: list[str] = []
    crit = False
    warn = False

    if payload.get("rc") != 0:
        crit = True
        reasons.append(f"rc={payload.get('rc')}")

    sections = payload.get("sections")
    if not isinstance(sections, Mapping):
        crit = True
        reasons.append("missing_sections")
    else:
        for name in REQUIRED_BACKUP_SECTIONS:
            sec = sections.get(name)
            if not isinstance(sec, Mapping) or sec.get("ok") is not True:
                crit = True
                reasons.append(f"section_not_ok:{name}")

    finished = _parse_iso_utc(payload.get("finished_at"))
    if finished is None:
        crit = True
        reasons.append("invalid_finished_at")
    else:
        age_hours = (now - finished).total_seconds() / 3600.0
        if age_hours > max_age_hours:
            crit = True
            reasons.append(f"stale_backup:{age_hours:.1f}h>{max_age_hours:.1f}h")

    offsite = payload.get("offsite_sync")
    offsite_status = (
        str(offsite.get("status", "unknown"))
        if isinstance(offsite, Mapping)
        else "unknown"
    )
    if offsite_status == "failed":
        crit = True
        reasons.append("offsite_sync_failed")
    elif offsite_status != "ok":
        # Single-disk local backup without offsite replication must never be green.
        warn = True
        reasons.append(f"offsite_not_ok:{offsite_status}")

    level = "crit" if crit else ("warn" if warn else "ok")
    return {
        "level": level,
        "reasons": reasons,
        "offsite_status": offsite_status,
    }


def evaluate_restore_drill_health(
    payload: Mapping[str, Any] | None,
    *,
    now_utc: datetime | None = None,
    max_age_days: float = 8.0,
) -> dict[str, Any]:
    """Return {'level': 'ok'|'warn'|'crit', 'reasons': [...]}."""
    now = now_utc or datetime.now(timezone.utc)
    if not isinstance(payload, Mapping):
        return {"level": "crit", "reasons": ["missing_restore_drill_status"]}

    reasons: list[str] = []
    crit = False

    if payload.get("rc") != 0:
        crit = True
        reasons.append(f"rc={payload.get('rc')}")

    checks = payload.get("checks")
    if not isinstance(checks, Mapping):
        crit = True
        reasons.append("missing_checks")
    else:
        for name in REQUIRED_DRILL_CHECKS:
            chk = checks.get(name)
            if not isinstance(chk, Mapping) or chk.get("ok") is not True:
                crit = True
                reasons.append(f"check_not_ok:{name}")

    finished = _parse_iso_utc(payload.get("finished_at"))
    if finished is None:
        crit = True
        reasons.append("invalid_finished_at")
    else:
        age_days = (now - finished).total_seconds() / 86400.0
        if age_days > max_age_days:
            crit = True
            reasons.append(f"stale_drill:{age_days:.1f}d>{max_age_days:.1f}d")

    return {
        "level": "crit" if crit else "ok",
        "reasons": reasons,
    }
