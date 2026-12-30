"""CLI for Transfermarkt P1 smart daily auto-refresh (525 leagues / ~222k players)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.transfermarkt.daily_refresh import (
    DEFAULT_DAILY_REFRESH_DIR,
    DEFAULT_MIN_RESCAN_HOURS,
    DEFAULT_STATE_FILE,
    LEGACY_JSON_STATE_FILE,
    build_live_client,
    build_targeted_refresh_plan,
    daily_refresh_status,
    daily_refresh_status_from_path,
    filter_due_players,
    load_daily_state,
    load_player_universe,
    migrate_daily_state_json_to_sqlite,
    pack_signal_packets,
    refresh_changed_players,
    scan_player_signals,
)
from scrapers.transfermarkt.orchestrator import planned_urls
from scrapers.transfermarkt.raw_store import RawResponseStore


def _parse_csv(raw: str | None) -> tuple[str, ...] | None:
    if not raw:
        return None
    items = tuple(tok.strip() for tok in raw.split(",") if tok.strip())
    if not items:
        raise ValueError("Empty CSV filter provided")
    return items


def _state_path(state_dir: Path, state_file: Path | None) -> Path:
    return state_file if state_file is not None else state_dir / DEFAULT_STATE_FILE


def _require_network_permission(dry_run: bool, permitted: bool, command: str) -> None:
    if not dry_run and not permitted:
        raise SystemExit(
            f"{command} makes metered proxy requests and requires --i-have-transport-permission (or --dry-run)"
        )


def _require_standing_policy(skip_check: bool) -> None:
    if skip_check:
        return
    try:
        from utils.transfermarkt_approval import (
            ApprovalError,
            validate_daily_refresh_standing_policy,
        )
    except ImportError:
        from dags.utils.transfermarkt_approval import (
            ApprovalError,
            validate_daily_refresh_standing_policy,
        )
    try:
        validate_daily_refresh_standing_policy()
    except (ApprovalError, ValueError) as exc:
        raise SystemExit(
            f"run-cycle standing policy check failed: {exc} (or --skip-policy-check)"
        ) from exc


def _emit(payload: dict[str, Any], summary_out: Path | None) -> None:
    if summary_out is not None:
        atomic_write_json(summary_out, payload)
    print(json.dumps(payload, indent=2, ensure_ascii=False))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--state-dir", type=Path, default=DEFAULT_DAILY_REFRESH_DIR)
        p.add_argument("--state-file", type=Path, default=None)
        p.add_argument("--leagues", help="Comma-separated league filter")
        p.add_argument("--players", help="Comma-separated player_id filter")
        p.add_argument("--min-rescan-hours", type=float, default=DEFAULT_MIN_RESCAN_HOURS)

    plan = sub.add_parser("plan", help="Dry-run universe & packet calculation (0 network, 0 Bronze writes)")
    _add_common(plan)
    plan.add_argument("--limit-players", type=int)

    scan = sub.add_parser("scan", help="Sweep due players via batched tmapi /players (100 IDs/req)")
    _add_common(scan)
    scan.add_argument("--limit-players", type=int)
    scan.add_argument("--max-packets", type=int)
    scan.add_argument("--max-minutes", type=float)
    scan.add_argument("--cycle-id", default=f"tm-daily-scan-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}")
    scan.add_argument("--seed-only", action="store_true")
    scan.add_argument("--dry-run", action="store_true")
    scan.add_argument("--i-have-transport-permission", action="store_true")
    scan.add_argument("--summary-out", type=Path)

    refresh = sub.add_parser("refresh-changed", help="Fetch changed career endpoints & upsert Bronze")
    _add_common(refresh)
    refresh.add_argument("--limit-players", type=int)
    refresh.add_argument("--players-per-commit", type=int, default=100)
    refresh.add_argument("--full-careers", action="store_true")
    refresh.add_argument("--max-minutes", type=float)
    refresh.add_argument("--cycle-id", default=f"tm-daily-refresh-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}")
    refresh.add_argument("--dry-run", action="store_true")
    refresh.add_argument("--i-have-transport-permission", action="store_true")
    refresh.add_argument("--summary-out", type=Path)

    cycle = sub.add_parser("run-cycle", help="Run bounded signal scan followed by targeted Bronze refresh")
    _add_common(cycle)
    cycle.add_argument("--limit-players", type=int)
    cycle.add_argument("--max-packets", type=int, default=2500)
    cycle.add_argument("--max-scan-minutes", type=float, default=210.0)
    cycle.add_argument("--max-changed-players", type=int, default=500)
    cycle.add_argument("--players-per-commit", type=int, default=100)
    cycle.add_argument("--full-careers", action="store_true")
    cycle.add_argument("--max-refresh-minutes", type=float, default=45.0)
    cycle.add_argument("--cycle-id", default=f"tm-daily-cycle-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}")
    cycle.add_argument("--seed-only", action="store_true")
    cycle.add_argument("--skip-policy-check", action="store_true")
    cycle.add_argument("--dry-run", action="store_true")
    cycle.add_argument("--i-have-transport-permission", action="store_true")
    cycle.add_argument("--summary-out", type=Path)

    status = sub.add_parser("status", help="Inspect persisted signal freshness and changed queue")
    _add_common(status)
    status.add_argument("--skip-iceberg", action="store_true")

    migrate = sub.add_parser(
        "migrate-state",
        help="Atomically migrate legacy JSON state into verified SQLite WAL DB (read-only on JSON)",
    )
    migrate.add_argument(
        "--json-path",
        type=Path,
        default=DEFAULT_DAILY_REFRESH_DIR / LEGACY_JSON_STATE_FILE,
    )
    migrate.add_argument(
        "--sqlite-path",
        type=Path,
        default=DEFAULT_DAILY_REFRESH_DIR / DEFAULT_STATE_FILE,
    )
    migrate.add_argument("--overwrite", action="store_true")
    migrate.add_argument("--summary-out", type=Path)
    return parser


def _cmd_plan(args: argparse.Namespace, *, writer: PyIcebergBronzeWriter | None = None) -> int:
    w = writer or PyIcebergBronzeWriter()
    universe = load_player_universe(
        w,
        leagues=_parse_csv(args.leagues),
        players=_parse_csv(args.players),
        limit=args.limit_players,
    )
    state = load_daily_state(_state_path(args.state_dir, args.state_file))
    due = filter_due_players(
        universe,
        state,
        now=datetime.now(timezone.utc),
        min_rescan_hours=args.min_rescan_hours,
    )
    packets = pack_signal_packets([e.player_id for e in due])
    payload = {
        "universe_players": len(universe),
        "leagues": len({e.league for e in universe}),
        "due_players": len(due),
        "packets": len(packets),
        "estimated_scan_minutes_at_11_rpm": round(len(packets) / 11.0, 1),
        "changed_queue_players": len(state["changed_queue"]),
    }
    _emit(payload, None)
    return 0


def _cmd_status(args: argparse.Namespace, *, writer: PyIcebergBronzeWriter | None = None) -> int:
    universe_count: int | None = None
    if not args.skip_iceberg:
        w = writer or PyIcebergBronzeWriter()
        universe = load_player_universe(
            w, leagues=_parse_csv(args.leagues), players=_parse_csv(args.players)
        )
        universe_count = len(universe)
    report = daily_refresh_status_from_path(
        _state_path(args.state_dir, args.state_file),
        universe_count=universe_count,
        min_rescan_hours=args.min_rescan_hours,
    )
    _emit(report, None)
    return 0


def main(
    argv: list[str] | None = None,
    *,
    writer: PyIcebergBronzeWriter | None = None,
    raw_store: RawResponseStore | None = None,
    client: Any = None,
) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "plan":
        return _cmd_plan(args, writer=writer)
    if args.command == "status":
        return _cmd_status(args, writer=writer)
    if args.command == "migrate-state":
        report = migrate_daily_state_json_to_sqlite(
            args.json_path,
            args.sqlite_path,
            overwrite=args.overwrite,
        )
        _emit(report, args.summary_out)
        return 0

    state_file = _state_path(args.state_dir, args.state_file)
    stop_flag = {"stop": False}

    def _on_sig(_signum, _frame):
        stop_flag["stop"] = True

    signal.signal(signal.SIGTERM, _on_sig)
    signal.signal(signal.SIGINT, _on_sig)

    w = writer or PyIcebergBronzeWriter()

    if args.command == "scan":
        _require_network_permission(args.dry_run, args.i_have_transport_permission, "scan")
        universe = load_player_universe(
            w,
            leagues=_parse_csv(args.leagues),
            players=_parse_csv(args.players),
            limit=args.limit_players,
        )
        if args.dry_run:
            return _cmd_plan(args, writer=w)
        tmapi_rpm = int(
            os.getenv("TM_DAILY_REFRESH_TMAPI_RPM")
            or os.getenv("TM_TMAPI_REQUESTS_PER_MINUTE")
            or "18"
        )
        live_client = client or build_live_client(
            cycle_id=args.cycle_id,
            task_id="daily_scan",
            rate_max_requests=tmapi_rpm,
            lane="tmapi",
        )
        try:
            summary = scan_player_signals(
                universe=universe,
                state_path=state_file,
                client=live_client,
                raw_store=raw_store or RawResponseStore.from_env(),
                cycle_id=args.cycle_id,
                min_rescan_hours=args.min_rescan_hours,
                max_packets=args.max_packets,
                max_duration_seconds=(
                    args.max_minutes * 60.0 if args.max_minutes is not None else None
                ),
                seed_only=args.seed_only,
                stop_check=lambda: stop_flag["stop"],
            )
        finally:
            if client is None:
                live_client.close()
        _emit(dataclasses.asdict(summary), args.summary_out)
        return 0 if summary.packet_errors == 0 else 1

    if args.command == "refresh-changed":
        _require_network_permission(
            args.dry_run, args.i_have_transport_permission, "refresh-changed"
        )
        if args.dry_run:
            state = load_daily_state(state_file)
            queued = sorted(state["changed_queue"], key=lambda item: int(item))
            if args.limit_players is not None:
                queued = queued[: args.limit_players]
            plans = [
                build_targeted_refresh_plan(
                    state["changed_queue"][pid],
                    cycle_id=args.cycle_id,
                    full_careers=args.full_careers,
                )
                for pid in queued
            ]
            _emit(
                {
                    "queued_total": len(state["changed_queue"]),
                    "players_planned": len(queued),
                    "http_urls_planned": sum(len(planned_urls(p)) for p in plans),
                    "signal_only_players": sum(1 for p in plans if not planned_urls(p)),
                },
                args.summary_out,
            )
            return 0
        live_client = client or build_live_client(
            cycle_id=args.cycle_id, task_id="daily_refresh_changed"
        )
        try:
            summary = refresh_changed_players(
                state_path=state_file,
                client=live_client,
                raw_store=raw_store or RawResponseStore.from_env(),
                writer=w,
                cycle_id=args.cycle_id,
                limit_players=args.limit_players,
                players_per_commit=args.players_per_commit,
                full_careers=args.full_careers,
                max_duration_seconds=(
                    args.max_minutes * 60.0 if args.max_minutes is not None else None
                ),
                stop_check=lambda: stop_flag["stop"],
            )
        finally:
            if client is None:
                live_client.close()
        _emit(dataclasses.asdict(summary), args.summary_out)
        return 0 if summary.players_failed == 0 else 1

    if args.command == "run-cycle":
        _require_network_permission(
            args.dry_run, args.i_have_transport_permission, "run-cycle"
        )
        _require_standing_policy(args.skip_policy_check or args.dry_run)
        universe = load_player_universe(
            w,
            leagues=_parse_csv(args.leagues),
            players=_parse_csv(args.players),
            limit=args.limit_players,
        )
        if args.dry_run:
            return _cmd_plan(args, writer=w)
        store = raw_store or RawResponseStore.from_env()
        live_client = client or build_live_client(
            cycle_id=args.cycle_id, task_id="daily_refresh_cycle"
        )
        try:
            scan_summary = scan_player_signals(
                universe=universe,
                state_path=state_file,
                client=live_client,
                raw_store=store,
                cycle_id=args.cycle_id,
                min_rescan_hours=args.min_rescan_hours,
                max_packets=args.max_packets,
                max_duration_seconds=args.max_scan_minutes * 60.0,
                seed_only=args.seed_only,
                stop_check=lambda: stop_flag["stop"],
            )
            refresh_summary = refresh_changed_players(
                state_path=state_file,
                client=live_client,
                raw_store=store,
                writer=w,
                cycle_id=args.cycle_id,
                limit_players=args.max_changed_players,
                players_per_commit=args.players_per_commit,
                full_careers=args.full_careers,
                max_duration_seconds=args.max_refresh_minutes * 60.0,
                stop_check=lambda: stop_flag["stop"],
            )
        finally:
            if client is None:
                live_client.close()
        payload = {
            "scan": dataclasses.asdict(scan_summary),
            "refresh": dataclasses.asdict(refresh_summary),
        }
        _emit(payload, args.summary_out)
        ok = scan_summary.packet_errors == 0 and refresh_summary.players_failed == 0
        return 0 if ok else 1

    raise ValueError(f"Unknown command: {args.command}")


if __name__ == "__main__":
    raise SystemExit(main())
