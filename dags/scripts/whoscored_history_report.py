"""Classify a WhoScored history chunk report (retryable-only chunks).

A chunk whose only failures are ``RetryableWork`` deferrals is routine: the
items carry their own ``retry_after`` and the next chunks pick them up.  Such
a chunk must neither alert nor colour the Airflow run red.  Used by
``dag_backfill_whoscored`` (callbacks, ``finalize_chunk``) and, as a CLI, by
its ``run_backfill_chunk`` task to turn a retryable-only runner exit into 0.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Optional, Sequence

_WORKER_FATAL_REASONS = frozenset({"timeout", "no_report", "spawn_failed"})


def is_routine_retryable_only_report(report: Any) -> bool:
    """Return True only when every failure in a history report is RetryableWork."""
    if (
        not isinstance(report, dict)
        or report.get("schema_version") != 3
        or report.get("command") != "history"
        or report.get("source_unavailable")
    ):
        return False
    history = report.get("history")
    if isinstance(history, dict):
        pace = history.get("pace")
        if isinstance(pace, dict) and pace.get("alert") is True:
            return False
        workers = history.get("workers")
        if isinstance(workers, list) and any(
            isinstance(w, dict) and w.get("reason") in _WORKER_FATAL_REASONS
            for w in workers
        ):
            return False

    details = report.get("error_details")
    if not isinstance(details, list) or not details:
        return False

    retryable_msgs: set[str] = set()
    allowed_error_strings: set[str] = set()
    for detail in details:
        if not isinstance(detail, dict):
            return False
        if detail.get("type") == "RetryableWork" and detail.get("retryable") is True:
            msg = detail.get("message")
            if not isinstance(msg, str) or not msg:
                return False
            retryable_msgs.add(msg)
            allowed_error_strings.add(msg)
            entity = detail.get("entity")
            scope = detail.get("scope")
            if isinstance(entity, str) and entity:
                if isinstance(scope, str) and scope:
                    allowed_error_strings.add(f"{entity} [{scope}]: {msg}")
                else:
                    allowed_error_strings.add(f"{entity}: {msg}")

    if not retryable_msgs:
        return False

    for detail in details:
        if detail.get("type") == "RetryableWork" and detail.get("retryable") is True:
            continue
        if (
            detail.get("entity") == "history"
            and detail.get("type") == "RuntimeError"
            and isinstance(detail.get("message"), str)
        ):
            parts = [p.strip() for p in detail["message"].split("; ") if p.strip()]
            if parts and all(part in retryable_msgs for part in parts):
                allowed_error_strings.add(detail["message"])
                allowed_error_strings.add(f"history: {detail['message']}")
                continue
        return False

    errors = report.get("errors")
    if errors is not None:
        if not isinstance(errors, list):
            return False
        if any(not isinstance(err, str) or err not in allowed_error_strings for err in errors):
            return False

    return True


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Exit 0 only when the report at ``argv[0]`` is retryable-only."""
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1:
        print("usage: whoscored_history_report.py REPORT_JSON", file=sys.stderr)
        return 2
    try:
        report = json.loads(Path(args[0]).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"history report unavailable: {exc}", file=sys.stderr)
        return 1
    if is_routine_retryable_only_report(report):
        print("history chunk: only RetryableWork deferrals; treated as success")
        return 0
    print("history chunk failed with non-retryable errors", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
