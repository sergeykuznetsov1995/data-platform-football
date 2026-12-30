"""Transfermarkt Wave 2 Phase D raw collector: archive player career JSON into the raw store.

Repository copy of the runtime collector
``/opt/airflow/logs/transfermarkt-core/wave2-build-20261210/collect_wave2_careers_raw.py``
(platform review TM-2).  Behaviour, request plan, checkpoint format and pacing are the same:

* targets = Wave 2 squad players (plan -> clubs -> squads checkpoint), minus players already
  collected by Wave 1 careers, first league occurrence wins;
* per player up to six career requests (market value, transfers, achievements, injury,
  absence, national career) built by the canonical ``CoreScopePlan``;
* every response goes to ``RawResponseStore`` through the metered gateway client and is
  indexed in ``wave2-careers-raw-checkpoint.json`` for zero-network Bronze replay
  (``run_transfermarkt_careers_replay.py``);
* the first WAF/challenge (HTTP 202/405/429, ``challenge``/``paused``) or transport stop
  ends the run at once with exit code 2; the partial player is saved and resumes later.

No Trino, no Bronze writes, no schedule: the script runs only when started by hand with
``--i-have-transport-permission``.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scrapers.base.atomic_state import atomic_write_json
from scrapers.transfermarkt.careers_replay import FENCED_MV_PLAYER_IDS
from scrapers.transfermarkt.orchestrator import (
    AchievementHolderTarget,
    CoreScopePlan,
    SectionTarget,
    planned_requests,
)

DEFAULT_WAVE2_DIR = Path("/opt/airflow/logs/transfermarkt-core/wave2-build-20261210")
DEFAULT_WAVE1_DIR = Path("/opt/airflow/logs/transfermarkt-core/wave1-build-20261129")
DEFAULT_CYCLE_ID = "tm-wave2-careers-raw-20261218"
CHECKPOINT_FILE = "wave2-careers-raw-checkpoint.json"
WAVE1_CAREER_COMPETITIONS = ("RU1", "GB1", "ES1", "IT1", "L1", "FR1", "RU2")
EXPECTED_RAW_PREFIX = "s3://warehouse/raw/transfermarkt"
EXPECTED_CONTROL_URL = "http://transfermarkt_gw:8899"
STOP_STATUS_CODES = frozenset({202, 405, 429})
LEASE_REFRESH_SECONDS = 2400.0
TMAPI_BASE = "https://tmapi.transfermarkt.technology"


@dataclass(frozen=True)
class CareerTarget:
    player_id: str
    league: str
    season: str
    edition_id: str


@dataclass(frozen=True)
class CollectSummary:
    targets_total: int
    remaining_at_start: int
    players_attempted: int
    players_completed_run: int
    complete_total: int
    stopped_reason: str | None
    requests: int
    provider_metered_bytes: int
    tmapi_stopped_reason: str | None = None
    web_stopped_reason: str | None = None
    tmapi_captures_run: int = 0
    web_captures_run: int = 0


def is_tmapi_url(url: str) -> bool:
    return (urlsplit(url).hostname or "").lower() == "tmapi.transfermarkt.technology"


def _save_compact_checkpoint(path: Path, data: Mapping[str, Any]) -> None:
    """Write compact atomic JSON checkpoint without pretty-print bloat."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        dict(data), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def player_career_requests(
    target: CareerTarget, *, cycle_id: str = DEFAULT_CYCLE_ID
) -> tuple[tuple[str, str], ...]:
    """Canonical ``(label, url)`` career requests for one player."""
    pid = target.player_id
    mv_ids = () if pid in FENCED_MV_PLAYER_IDS else (pid,)
    plan = CoreScopePlan(
        league=target.league,
        season=target.season,
        scope_id=scope_id_for(target),
        cycle_id=cycle_id,
        edition_id=target.edition_id,
        market_value_player_ids=mv_ids,
        transfer_player_ids=mv_ids,
        achievement_holders=(AchievementHolderTarget("player", pid),),
        section_targets=(
            SectionTarget("player_injury_history", f"{TMAPI_BASE}/player/{pid}/injury"),
            SectionTarget("player_absence_history", f"{TMAPI_BASE}/player/{pid}/absence"),
            SectionTarget(
                "national_career", f"{TMAPI_BASE}/player/{pid}/national-career-history"
            ),
        ),
    )
    return planned_requests(plan)


def scope_id_for(target: CareerTarget) -> str:
    return f"wave2-career-{target.league}-{target.player_id}"


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_wave1_done_players(wave1_dir: Path) -> set[str]:
    """Players already collected by Wave 1 careers (skipped by Wave 2)."""
    clubs = _read_json(wave1_dir / "wave1-clubs.json")["by_competition"]
    squads = _read_json(wave1_dir / "wave1-squads-checkpoint.json")
    done: set[str] = set()
    for competition_id in WAVE1_CAREER_COMPETITIONS:
        info = clubs.get(competition_id)
        if not info:
            continue
        edition_id = str(info["edition_id"])
        for club_id in info.get("club_ids", []):
            squad = squads.get(f"{club_id}:{edition_id}")
            if squad:
                done.update(str(pid) for pid in squad.get("players", []))
    return done


def load_wave2_targets(
    wave2_dir: Path, *, skip_players: set[str] | frozenset[str] = frozenset()
) -> list[CareerTarget]:
    """Ordered unique Wave 2 career targets (plan priority order, first league wins)."""
    plan_doc = _read_json(wave2_dir / "wave2-plan.json")
    by_competition = _read_json(wave2_dir / "wave2-clubs.json")["by_competition"]
    squads = _read_json(wave2_dir / "wave2-squads-checkpoint.json")
    targets: list[CareerTarget] = []
    seen = set(skip_players)
    for row in plan_doc["scopes"]:
        competition_id = row["competition_id"]
        edition_id = str(row["edition_id"])
        season = str(row["canonical_season"])
        info = by_competition.get(competition_id)
        if not info:
            continue
        for club_id in info.get("club_ids", []):
            squad = squads.get(f"{club_id}:{edition_id}")
            if not squad:
                continue
            for raw_pid in squad.get("players", []):
                pid = str(raw_pid)
                if pid not in seen:
                    seen.add(pid)
                    targets.append(CareerTarget(pid, competition_id, season, edition_id))
    return targets


def stop_reason_for(outcome: Any) -> str | None:
    """WAF/challenge stop for one fetch outcome, or ``None`` to continue."""
    status_code = getattr(outcome, "status_code", None)
    error = str(getattr(outcome, "error", None) or "")
    lowered = error.lower()
    if status_code in STOP_STATUS_CODES or "challenge" in lowered or "paused" in lowered:
        return f"challenge_stop: {status_code} {getattr(outcome, 'error', None)}"
    return None


def _status_value(outcome: Any) -> str:
    status = getattr(outcome, "status", None)
    return str(getattr(status, "value", status))


def collect_careers_raw(
    targets: Sequence[CareerTarget],
    checkpoint: MutableMapping[str, dict[str, Any]],
    *,
    client_factory: Callable[[], Any] | None = None,
    tmapi_client_factory: Callable[[], Any] | None = None,
    web_client_factory: Callable[[], Any] | None = None,
    close_client: Callable[[Any], None],
    save_checkpoint: Callable[[Mapping[str, Any]], None],
    traffic_snapshot: Callable[[], Mapping[str, Any]] = dict,
    cycle_id: str = DEFAULT_CYCLE_ID,
    stop_requested: Callable[[], bool] = lambda: False,
    max_players: int | None = None,
    max_duration_seconds: float | None = None,
    lease_refresh_seconds: float = LEASE_REFRESH_SECONDS,
    monotonic: Callable[[], float] = time.monotonic,
    log: Callable[[str], None] = lambda line: print(line, flush=True),
) -> CollectSummary:
    """Fetch missing career captures; dual-lane mode decouples tmapi and ceapi."""
    pending = [t for t in targets if not checkpoint.get(t.player_id, {}).get("complete")]
    remaining = pending if max_players is None else pending[: max(0, max_players)]
    dual_lane = tmapi_client_factory is not None and web_client_factory is not None
    if not dual_lane and client_factory is None:
        raise ValueError("Provide client_factory or both tmapi_client_factory and web_client_factory")
    log(
        f"WAVE2_CAREERS_RAW total={len(targets)} done={len(targets) - len(pending)} "
        f"remaining={len(pending)} this_run={len(remaining)} dual_lane={dual_lane}"
    )
    if not remaining:
        return _summary(targets, checkpoint, 0, 0, 0, None, traffic_snapshot())

    if dual_lane:
        assert tmapi_client_factory is not None and web_client_factory is not None
        return _collect_careers_raw_dual_lane(
            targets,
            remaining,
            checkpoint,
            tmapi_client_factory=tmapi_client_factory,
            web_client_factory=web_client_factory,
            close_client=close_client,
            save_checkpoint=save_checkpoint,
            traffic_snapshot=traffic_snapshot,
            cycle_id=cycle_id,
            stop_requested=stop_requested,
            max_duration_seconds=max_duration_seconds,
            lease_refresh_seconds=lease_refresh_seconds,
            monotonic=monotonic,
            log=log,
        )

    assert client_factory is not None
    stopped_reason: str | None = None
    players_attempted = 0
    players_done_run = 0
    started = monotonic()
    client = client_factory()
    client_started = started
    try:
        for idx, target in enumerate(remaining, 1):
            if stop_requested():
                stopped_reason = "signal_stop"
                break
            if max_duration_seconds is not None and monotonic() - started >= max_duration_seconds:
                stopped_reason = "max_duration_reached"
                break
            if monotonic() - client_started > lease_refresh_seconds:
                close_client(client)
                client = client_factory()
                client_started = monotonic()

            pid = target.player_id
            players_attempted += 1
            entry = checkpoint.get(pid) or {
                "player_id": pid,
                "league": target.league,
                "season": target.season,
                "edition_id": target.edition_id,
                "captures": {},
                "complete": False,
            }
            requests = player_career_requests(target, cycle_id=cycle_id)
            all_ok = True
            for label, url in requests:
                if url in entry["captures"]:
                    continue
                try:
                    outcome = client.fetch(
                        url,
                        as_json=True,
                        max_attempts=4,
                        label=label,
                        context={"cycle_id": cycle_id, "scope_id": scope_id_for(target)},
                    )
                except Exception as exc:  # fail closed: any transport stop ends the run
                    stopped_reason = f"stop_signal: {type(exc).__name__}: {exc}"
                    all_ok = False
                    break
                stop = stop_reason_for(outcome)
                if stop is not None:
                    stopped_reason = stop
                    all_ok = False
                    break
                if getattr(outcome, "raw_capture_id", None):
                    entry["captures"][url] = {
                        "label": label,
                        "capture_id": outcome.raw_capture_id,
                        "status": _status_value(outcome),
                        "status_code": outcome.status_code,
                    }
                else:
                    all_ok = False
                    entry["last_error"] = (
                        f"{label}: {_status_value(outcome)} {outcome.status_code} {outcome.error}"
                    )

            if stopped_reason:
                checkpoint[pid] = entry
                save_checkpoint(checkpoint)
                log(f"STOP at {idx}/{len(remaining)} ({target.league}:{pid}): {stopped_reason}")
                break

            if all_ok and len(entry["captures"]) == len(requests):
                entry["complete"] = True
                entry["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
                players_done_run += 1
            checkpoint[pid] = entry
            if idx % 10 == 0 or idx == len(remaining):
                save_checkpoint(checkpoint)
            if idx % 25 == 0 or idx == len(remaining):
                snap = traffic_snapshot()
                log(
                    f"PROGRESS {idx}/{len(remaining)} done_run={players_done_run} "
                    f"league={target.league} req={snap.get('requests')} "
                    f"mib={(snap.get('provider_metered_bytes') or 0) / 1048576:.2f}"
                )
    finally:
        save_checkpoint(checkpoint)
        close_client(client)

    summary = _summary(
        targets,
        checkpoint,
        len(remaining),
        players_attempted,
        players_done_run,
        stopped_reason,
        traffic_snapshot(),
    )
    log(
        f"WAVE2_CAREERS_RAW_DONE complete={summary.complete_total}/{summary.targets_total} "
        f"done_run={players_done_run} stopped={stopped_reason} req={summary.requests} "
        f"mib={summary.provider_metered_bytes / 1048576:.2f}"
    )
    return summary


def _collect_careers_raw_dual_lane(
    targets: Sequence[CareerTarget],
    remaining: Sequence[CareerTarget],
    checkpoint: MutableMapping[str, dict[str, Any]],
    *,
    tmapi_client_factory: Callable[[], Any],
    web_client_factory: Callable[[], Any],
    close_client: Callable[[Any], None],
    save_checkpoint: Callable[[Mapping[str, Any]], None],
    traffic_snapshot: Callable[[], Mapping[str, Any]],
    cycle_id: str,
    stop_requested: Callable[[], bool],
    max_duration_seconds: float | None,
    lease_refresh_seconds: float,
    monotonic: Callable[[], float],
    log: Callable[[str], None],
) -> CollectSummary:
    lock = threading.Lock()
    attempted_pids: set[str] = set()
    state = {"players_done_run": 0, "dirty_captures": 0}
    started = monotonic()

    def _run_lane(lane_name: str, factory: Callable[[], Any]) -> tuple[str | None, int]:
        lane_stop: str | None = None
        lane_captures = 0
        want_tmapi = lane_name == "tmapi"
        client = None
        client_started = 0.0
        try:
            for idx, target in enumerate(remaining, 1):
                if stop_requested():
                    lane_stop = "signal_stop"
                    break
                if max_duration_seconds is not None and monotonic() - started >= max_duration_seconds:
                    lane_stop = "max_duration_reached"
                    break
                all_requests = player_career_requests(target, cycle_id=cycle_id)
                lane_requests = [
                    (label, url) for label, url in all_requests if is_tmapi_url(url) == want_tmapi
                ]
                pid = target.player_id
                with lock:
                    entry = checkpoint.get(pid)
                    existing_urls = set((entry or {}).get("captures", {}))
                todo = [(label, url) for label, url in lane_requests if url not in existing_urls]
                if not todo:
                    continue

                if client is None or monotonic() - client_started > lease_refresh_seconds:
                    if client is not None:
                        old_client = client
                        client = None
                        close_client(old_client)
                    try:
                        client = factory()
                    except Exception as exc:
                        lane_stop = f"stop_signal: {type(exc).__name__}: {exc}"
                        break
                    client_started = monotonic()

                with lock:
                    attempted_pids.add(pid)
                    entry = checkpoint.setdefault(
                        pid,
                        {
                            "player_id": pid,
                            "league": target.league,
                            "season": target.season,
                            "edition_id": target.edition_id,
                            "captures": {},
                            "complete": False,
                        },
                    )

                for label, url in todo:
                    if stop_requested():
                        lane_stop = "signal_stop"
                        break
                    if max_duration_seconds is not None and monotonic() - started >= max_duration_seconds:
                        lane_stop = "max_duration_reached"
                        break
                    try:
                        outcome = client.fetch(
                            url,
                            as_json=True,
                            max_attempts=4,
                            label=label,
                            context={"cycle_id": cycle_id, "scope_id": scope_id_for(target)},
                        )
                    except Exception as exc:
                        lane_stop = f"stop_signal: {type(exc).__name__}: {exc}"
                        break
                    stop = stop_reason_for(outcome)
                    if stop is not None:
                        lane_stop = stop
                        break
                    with lock:
                        entry = checkpoint[pid]
                        if getattr(outcome, "raw_capture_id", None):
                            entry["captures"][url] = {
                                "label": label,
                                "capture_id": outcome.raw_capture_id,
                                "status": _status_value(outcome),
                                "status_code": outcome.status_code,
                            }
                            lane_captures += 1
                            state["dirty_captures"] += 1
                            expected_urls = {req_url for _, req_url in all_requests}
                            if (
                                not entry.get("complete")
                                and expected_urls.issubset(entry["captures"].keys())
                                and all(
                                    entry["captures"][req_url].get("capture_id")
                                    for req_url in expected_urls
                                )
                            ):
                                entry["complete"] = True
                                entry["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
                                state["players_done_run"] += 1
                        else:
                            entry["last_error"] = (
                                f"{label}: {_status_value(outcome)} {outcome.status_code} {outcome.error}"
                            )

                if lane_stop:
                    with lock:
                        save_checkpoint(checkpoint)
                        state["dirty_captures"] = 0
                    log(f"STOP[{lane_name}] at {idx}/{len(remaining)} ({target.league}:{pid}): {lane_stop}")
                    break

                with lock:
                    if state["dirty_captures"] >= 20 or idx == len(remaining):
                        save_checkpoint(checkpoint)
                        state["dirty_captures"] = 0
                if idx % 25 == 0 or idx == len(remaining):
                    snap = traffic_snapshot()
                    log(
                        f"PROGRESS[{lane_name}] {idx}/{len(remaining)} "
                        f"done_run={state['players_done_run']} lane_cap={lane_captures} "
                        f"req={snap.get('requests')} "
                        f"mib={(snap.get('provider_metered_bytes') or 0) / 1048576:.2f}"
                    )
        finally:
            if client is not None:
                close_client(client)
            with lock:
                save_checkpoint(checkpoint)
                state["dirty_captures"] = 0
        return lane_stop, lane_captures

    with ThreadPoolExecutor(max_workers=2) as pool:
        tmapi_future = pool.submit(_run_lane, "tmapi", tmapi_client_factory)
        web_future = pool.submit(_run_lane, "web", web_client_factory)
        tmapi_stop, tmapi_captures = tmapi_future.result()
        web_stop, web_captures = web_future.result()

    if tmapi_stop == web_stop:
        combined_stop = tmapi_stop
    elif tmapi_stop and web_stop:
        combined_stop = f"tmapi={tmapi_stop}; web={web_stop}"
    else:
        combined_stop = tmapi_stop or web_stop

    summary = _summary(
        targets,
        checkpoint,
        len(remaining),
        len(attempted_pids),
        state["players_done_run"],
        combined_stop,
        traffic_snapshot(),
        tmapi_stopped_reason=tmapi_stop,
        web_stopped_reason=web_stop,
        tmapi_captures_run=tmapi_captures,
        web_captures_run=web_captures,
    )
    log(
        f"WAVE2_CAREERS_RAW_DONE complete={summary.complete_total}/{summary.targets_total} "
        f"done_run={summary.players_completed_run} tmapi_cap={tmapi_captures} web_cap={web_captures} "
        f"stopped={combined_stop} req={summary.requests} "
        f"mib={summary.provider_metered_bytes / 1048576:.2f}"
    )
    return summary


def _summary(
    targets: Sequence[CareerTarget],
    checkpoint: Mapping[str, Mapping[str, Any]],
    remaining: int,
    attempted: int,
    done_run: int,
    stopped_reason: str | None,
    snap: Mapping[str, Any],
    *,
    tmapi_stopped_reason: str | None = None,
    web_stopped_reason: str | None = None,
    tmapi_captures_run: int = 0,
    web_captures_run: int = 0,
) -> CollectSummary:
    return CollectSummary(
        targets_total=len(targets),
        remaining_at_start=remaining,
        players_attempted=attempted,
        players_completed_run=done_run,
        complete_total=sum(1 for v in checkpoint.values() if v.get("complete")),
        stopped_reason=stopped_reason,
        requests=int(snap.get("requests") or 0),
        provider_metered_bytes=int(snap.get("provider_metered_bytes") or 0),
        tmapi_stopped_reason=tmapi_stopped_reason,
        web_stopped_reason=web_stopped_reason,
        tmapi_captures_run=tmapi_captures_run,
        web_captures_run=web_captures_run,
    )


def _build_live_client(
    provider: Any,
    ledger: Any,
    raw_store: Any,
    cycle_id: str,
    *,
    lane: str = "default",
    rate_max_requests: int = 11,
) -> Any:
    from scrapers.transfermarkt.client import TransfermarktHttpClient
    from scrapers.utils.rate_limiter import RateLimiter

    lease_metadata: dict[str, Any] = {
        "dag_id": "dag_ingest_transfermarkt",
        "run_id": cycle_id,
        "task_id": f"wave2_careers_raw_{lane}",
        "scope": "wave2_careers_raw",
    }
    if lane == "tmapi":
        lease_metadata["lane"] = "tmapi"
    client = TransfermarktHttpClient(
        lease_provider=provider,
        traffic_ledger=ledger,
        raw_store=raw_store,
        require_raw_store=True,
        rate_limiter=RateLimiter(max_requests=rate_max_requests, window_seconds=60, burst_size=1),
        lease_metadata=lease_metadata,
        lease_ttl_seconds=3600,
        timeout_seconds=30,
    )
    client.begin_request_scope(request_attempt_budget=6000)
    return client


def _safe_close(client: Any) -> None:
    from scrapers.transfermarkt.models import ProxyRequiredError

    try:
        client.close()
    except ProxyRequiredError as exc:
        if "401" not in str(exc):
            raise
        print(f"WARN ignoring 401 on expired lease close: {exc}", flush=True)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("plan", "Print target counts from the Wave 2 checkpoints (0 network)"),
        ("collect", "Fetch missing career captures through the metered gateway"),
    ):
        cmd = sub.add_parser(name, help=help_text)
        cmd.add_argument("--wave2-dir", type=Path, default=DEFAULT_WAVE2_DIR)
        cmd.add_argument("--wave1-dir", type=Path, default=DEFAULT_WAVE1_DIR)
        cmd.add_argument("--checkpoint-path", type=Path)
        cmd.add_argument("--cycle-id", default=DEFAULT_CYCLE_ID)
    collect = sub.choices["collect"]
    collect.add_argument("--max-players", type=int)
    collect.add_argument("--max-minutes", type=float)
    collect.add_argument(
        "--tmapi-rpm",
        type=int,
        default=int(
            os.getenv("TM_WAVE2_TMAPI_RPM")
            or os.getenv("TM_TMAPI_REQUESTS_PER_MINUTE")
            or "18"
        ),
    )
    collect.add_argument("--web-rpm", type=int, default=int(os.getenv("TM_WAVE2_WEB_RPM", "11")))
    collect.add_argument("--summary-out", type=Path)
    collect.add_argument(
        "--i-have-transport-permission",
        action="store_true",
        help="Required: collect makes metered proxy requests to Transfermarkt",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    checkpoint_path = args.checkpoint_path or args.wave2_dir / CHECKPOINT_FILE
    targets = load_wave2_targets(
        args.wave2_dir, skip_players=load_wave1_done_players(args.wave1_dir)
    )
    checkpoint: dict[str, dict[str, Any]] = (
        _read_json(checkpoint_path) if checkpoint_path.exists() else {}
    )

    if args.command == "plan":
        complete = sum(1 for t in targets if checkpoint.get(t.player_id, {}).get("complete"))
        print(
            json.dumps(
                {"targets_total": len(targets), "complete": complete, "remaining": len(targets) - complete},
                sort_keys=True,
            )
        )
        return 0

    if not args.i_have_transport_permission:
        print("collect makes metered proxy requests and requires --i-have-transport-permission", file=sys.stderr)
        return 2

    from scrapers.transfermarkt.client import ProxyFilterLeaseProvider
    from scrapers.transfermarkt.models import SharedTrafficLedger
    from scrapers.transfermarkt.raw_store import RawResponseStore

    raw_store = RawResponseStore.from_env()
    if raw_store.uri_prefix != EXPECTED_RAW_PREFIX:
        raise SystemExit(f"unexpected raw store prefix: {raw_store.uri_prefix}")
    control_url = os.environ["TM_PROXY_CONTROL_URL"]
    if control_url != EXPECTED_CONTROL_URL:
        raise SystemExit(f"unexpected proxy control url: {control_url}")

    stop_flag = {"stop": False}

    def _on_signal(signum: int, _frame: Any) -> None:
        stop_flag["stop"] = True
        print(f"SIGNAL {signum} received; stopping cleanly after current player", flush=True)

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    ledger = SharedTrafficLedger(
        hard_provider_bytes=200 * 1024 * 1024,
        soft_provider_bytes=195 * 1024 * 1024,
        retry_limit=400,
    )
    tmapi_provider = ProxyFilterLeaseProvider(control_url)
    web_provider = ProxyFilterLeaseProvider(control_url)
    summary = collect_careers_raw(
        targets,
        checkpoint,
        tmapi_client_factory=lambda: _build_live_client(
            tmapi_provider, ledger, raw_store, args.cycle_id,
            lane="tmapi", rate_max_requests=args.tmapi_rpm,
        ),
        web_client_factory=lambda: _build_live_client(
            web_provider, ledger, raw_store, args.cycle_id,
            lane="default", rate_max_requests=args.web_rpm,
        ),
        close_client=_safe_close,
        save_checkpoint=lambda data: _save_compact_checkpoint(checkpoint_path, data),
        traffic_snapshot=ledger.snapshot,
        cycle_id=args.cycle_id,
        stop_requested=lambda: stop_flag["stop"],
        max_players=args.max_players,
        max_duration_seconds=args.max_minutes * 60.0 if args.max_minutes else None,
    )
    if args.summary_out:
        atomic_write_json(args.summary_out, asdict(summary))
    return 0 if summary.stopped_reason in (None, "max_duration_reached") else 2


if __name__ == "__main__":
    raise SystemExit(main())
