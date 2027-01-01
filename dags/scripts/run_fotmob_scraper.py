#!/usr/bin/env python3
"""
FotMob Scraper Runner Script
============================

Standalone runner for source-native FotMob ingestion.
Called from Airflow via BashOperator to avoid memory issues with PythonOperator.

Pure HTTP — FotMob's public ``/api/data`` endpoints require no browser, no
Cloudflare bypass and no cookies.
"""

import argparse
import hashlib
import json
import logging
import math
import os
import re
import signal
import sys
import tempfile
import time
from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from scrapers.fotmob.repository import DISCOVERY_INVENTORY_SCOPES

from scrapers.fotmob.match_refresh import MATCH_SETTLE_MARGIN, match_refresh, match_time, source_observed_at
from scrapers.fotmob.domain import ScopeRef, SeasonBundle
from scrapers.fotmob.wave_memory import (
    WaveMap,
    WaveStore,
    WaveStoreError,
    compact_late_bundle,
)
from scrapers.fotmob.interruption import FotMobTerminated
from scrapers.fotmob.shared_rate_limiter import (
    FOTMOB_SHARED_RPM as FOTMOB_SHARED_RPM_CEILING,
)
from scrapers.fotmob.writer_lock import WriterLockBusy, writer_lock

from scrapers.fotmob.scope_codec import format_scope_token, parse_scope_groups
from scrapers.fotmob.source_refresh import (
    REPLAY_MISSING_INPUT_PROOF_SCHEMA as REPLAY_MISSING_INPUT_SCHEMA,
)
from scrapers.fotmob.heatmap_collector import (
    HEATMAP_COLLECTOR_DEADLINE,
    HEATMAP_COLLECTOR_ENTITIES,
    HEATMAP_COLLECTOR_MATCH_LIMIT,
    HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
    HEATMAP_COLLECTOR_MAX_REQUESTS,
    HEATMAP_COLLECTOR_MODE,
    HEATMAP_COLLECTOR_PROFILE,
    HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
    heatmap_collector_matches_sha256,
    heatmap_collector_plan_signature,
    normalize_heatmap_collector_matches,
)
from scrapers.fotmob.player_collector import (
    PLAYER_COLLECTOR_DEADLINE,
    PLAYER_COLLECTOR_ENTITIES,
    PLAYER_COLLECTOR_MAX_DIRECT_MIB,
    PLAYER_COLLECTOR_MAX_REQUESTS,
    PLAYER_COLLECTOR_MODE,
    PLAYER_COLLECTOR_PLAYER_LIMIT,
    PLAYER_COLLECTOR_PROFILE,
    PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
    normalize_player_collector_ids,
    player_collector_ids_sha256,
    player_collector_plan_signature,
)
from scrapers.fotmob.transfers import (
    TRANSFER_MAX_DIRECT_MIB,
    TRANSFER_MAX_REQUESTS,
    TRANSFER_MODE,
    TRANSFER_POLICY,
    TRANSFER_PROFILE,
    TRANSFER_RPM,
    TransferState,
    read_transfer_status,
    transfer_journal_signature,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ``refresh`` is a runner-only mode: it plans and writes exactly like ``daily``
# (current selected/latest seasons of the whole included men's catalog,
# stalest-first) but is meant to run bounded (``--season-limit``) and rotating
# from the continuous refresh DAG, without the pinned 21-competition daily
# contract.  It maps onto ``RunMode.DAILY`` internally so the source planner
# enum stays untouched; the report keeps ``mode="refresh"`` for DAG routing.
NATIVE_MODES = (
    "discover",
    "daily",
    "backfill",
    "replay",
    "refresh",
    PLAYER_COLLECTOR_MODE,
    HEATMAP_COLLECTOR_MODE,
    TRANSFER_MODE,
)
NATIVE_ENTITIES = frozenset(
    {"season", "leaderboards", "matches", "teams", "players", "transfers"}
)
DEFAULT_NATIVE_ENTITIES = frozenset({"season", "leaderboards"})
NATIVE_PRIMARY_COUNTS = {
    "competition_catalog": "competitions",
    "competition_seasons": "seasons",
    "season_bundle": "matches",
    "leaderboards": "rows",
    "transfer_events": "events",
    "match_payloads": "rows",
    "team_snapshots": "teams",
    "player_snapshots": "players",
    "scope_completion": "scopes",
    "competition_completion": "competitions",
    "current_views": "views",
}
_MISSING_PLAYER_RAW_ERROR = "no raw-bearing v1/v2 player manifest for offline replay"
_SOURCE_GAP_RETRY_REASON = "source-advertised finished match payloads absent"
_SOURCE_GAP_REASON = (
    "two successful fetches lacked source-advertised finished match payloads"
)
# Стойкая ошибка источника по одному сезону (#2697): сайт неделями отвечает
# HTTP 5xx на season bundle (лига 9138, сезоны 2013/2014–2016/2017, с 27.11),
# а общий потолок повтора 24 ч возвращал сезон каждый день — по красной волне
# backfill на сезон. Первые ошибки идут по общим ступеням повтора; с 5-й подряд
# сезон отложен: повтор редкий, а отказ на плановой перепроверке отложенного
# сезона волны не красит. Успех обнуляет счётчик.
_SOURCE_SERVER_ERROR_REASON = "source_server_error"
_SOURCE_SERVER_ERROR_PARK_AFTER = 5
# Задержка отложенного сезона по номеру ошибки начиная с PARK_AFTER; последняя
# равна `planner.SOURCE_GAP_REVIEW_AFTER`.
_SOURCE_SERVER_ERROR_DELAYS = (
    timedelta(days=3), timedelta(days=3), timedelta(days=3),
    timedelta(days=7), timedelta(days=7), timedelta(days=7), timedelta(days=7),
    timedelta(days=30),
)
_CAMPAIGN_SCOPE_ENTITIES = frozenset({"season", "matches"})
# Порог простоя полосы истории: сколько полоса может не закрывать НИ ОДНОГО
# скоупа, прежде чем волна признаётся красной. 24 ч — максимальный штатный
# бэкофф повтора (`_scope_retry_due`) и он же `planner.TERMINAL_RETRY_AFTER`,
# плюс ~12 ч на самую длинную волну: раньше 36 ч «полоса стоит» недоказуемо.
# Замер 08.09 по 27 backfill-волнам за 21 сутки: при 36 ч не краснеет ни одна
# здоровая волна (самый длинный разрыв между закрытиями исправной полосы —
# 44 ч, из них 16 ч фактического простоя: кандидат в дыру считается
# активностью), а шесть суток слепоты 26.08–01.09 (#1227) краснеют.
LANE_STALL_AFTER = timedelta(hours=36)
BACKFILL_DISCOVERY_REUSE_TTL = timedelta(hours=6)
REFRESH_DISCOVERY_REUSE_TTL = timedelta(hours=2)

PUBLICATION_BINDING_ARGUMENTS = {
    "schema": "publication_schema",
    "source": "publication_source",
    "owner": "publication_owner",
    "data_interval_start": "publication_data_interval_start",
    "data_interval_end": "publication_data_interval_end",
    "runtime_fingerprint": "publication_runtime_fingerprint",
}
_ACTIVE_PUBLICATION_GENERATION: str | None = None
FOTMOB_SCOPE_JSON_ENV = "FOTMOB_SCOPE_JSON"

# Кулдаун успешно закрытого скоупа текущей полосы. 48 часов означают «турнир
# обойдён, можно не возвращаться», но флаг `finished` матчу проставляет именно
# обход расписания: живой замер интервалов между касаниями текущего сезона даёт
# p50 58,3 ч и p90 152,6 ч, поэтому сыгранный матч ждёт флага двое-трое суток, а
# без флага не качается его карточка (#1193, `include_unfinished=False`). Долг
# «сыграно по времени, но без флага» на 20.08 — 172 матча, из них 165 моложе трёх
# суток, то есть это ровно цена кулдауна.
#
# Поэтому срок выбирается по ОБЯЗАТЕЛЬСТВУ, а не константой: если в расписании
# остались матчи, чьё начало прошло, а терминального статуса нет, скоуп должен
# вернуться на ближайшем ране. Спрос растёт только у тех турниров, у которых
# обязательство реально висит (20.08 это 28-31 из 450), и почти весь прирост —
# дешёвый `not_modified` (1006 из 1554 обращений `league_season` за 7 суток).
#
# Известный хвост: матч, которому источник НИКОГДА не проставит терминальный
# статус (брошенный, снятый не тем полем), держит свой турнир на коротком сроке
# бессрочно. Цена этого — один дешёвый `league_season` на ран, а таких матчей
# живьём два в одном турнире, поэтому потолка на число коротких сроков нет:
# он усложнил бы правило ради случая, которого пока нет.
CURRENT_SCOPE_COOLDOWN = timedelta(hours=48)
CURRENT_SCOPE_OBLIGATION_COOLDOWN = timedelta(hours=2)
# Сколько ждать ПОСЛЕ начала матча, прежде чем идти за его флагом: полтора часа
# игры плюс запас на то, что источник проставляет терминальный статус не мгновенно.
# Короткий возврат скоупа ради матча, по которому источник ответил «данных нет»
# (#1450): дыра считается подтверждённой после двух ранов с промежутком не меньше
# двух часов (или после трёх любых); спустя трое суток от начала матча короткого
# возврата ради него нет. Это потолок коротких ВОЗВРАТОВ СКОУПА, не запросов на
# матч — см. docstring `_unconfirmed_gap_matches`.
SOURCE_GAP_CONFIRM_SPREAD = timedelta(hours=2)
SOURCE_GAP_MAX_ATTEMPTS = 3
SOURCE_GAP_RETRY_WINDOW = timedelta(hours=72)

# Единственность писателя bronze (B7). max_active_runs=1 сериализует только
# DagRun'ы одного дага, а ручной добор и осиротевший скрапер (PPid=1) пишут в те
# же таблицы мимо неё; ретрая на конфликт коммита у FotMob нет. Advisory-замок
# сессии освобождается сам, когда соединение умирает, — поэтому убитый SIGKILL
# ран не оставляет висящего замка, в отличие от записи-владельца в таблице.
#
# Замок держится ровно на время ФИЗИЧЕСКОЙ записи (`WRITER_LOCK_SCOPE`), а не на
# весь ран: запись занимает 0,33 % длительности волны, и замок на ран отдавал
# кампании истории только промежутки между волнами (волны занимают 66-88 %
# суток). Отсюда и ожидание вместо мгновенного отказа: второй писатель ждёт
# чужой flush (десятки секунд), а красным становится лишь тогда, когда держатель
# явно зависает.
WRITER_LOCK_ENV = "FOTMOB_WRITER_LOCK"
# Общий потолок запросов к источнику. Локальный token bucket остаётся у каждого
# процесса своим (--requests-per-minute), но суммарно к FotMob уходит не больше
# этого числа — сегодня 60/мин, ровно та нагрузка, которую источник видит от
# одной волны. Раньше суммарный потолок держался лишь тем, что замок писателя
# исключал одновременную работу волны и кампании.
FOTMOB_SHARED_RPM_ENV = "FOTMOB_SHARED_RPM"
# Маркер узкого замка: по нему драйвер кампании отличает дерево, в котором волна
# и юнит могут писать одновременно, от прежнего с замком на весь ран.
WRITER_LOCK_SCOPE = "flush"
# Чужой flush по замеру 30-60 с, перестройка 18 вью — порядка минуты. Десять
# минут покрывают самый долгий flush с запасом; всё, что дольше, — зависший
# держатель, и о нём лучше узнать красным раном, чем ждать час.
WRITER_LOCK_WAIT_SECONDS = 600.0
WRITER_LOCK_POLL_SECONDS = 2.0
# How often a wave logs its memory (#2548): the end-of-wave growth seen in
# production was not reproduced offline, so the wave reports itself.
WAVE_MEMORY_REPORT_SECONDS = 300.0
_WRITER_LOCK_KEY = int.from_bytes(
    hashlib.blake2b(b"fotmob-bronze-writer", digest_size=8).digest(),
    "big",
    signed=True,
)


def _publication_from_args(args) -> dict[str, Any] | None:
    """Return the canonical generation identity supplied by the owner DAG.

    ``None`` disables the publication machinery for this run: either the
    ceremony is not deployed and no ``--publication-*`` argument was given
    (ad-hoc run), or the owner DAG handed over an explicit ceremony-disabled
    stub.  With a deployed ceremony the arguments stay exactly as mandatory
    as before, and a partial set always fails.
    """

    from utils.fotmob_publication import (
        FOTMOB_PUBLICATION_DISABLED_SCHEMA,
        fotmob_ceremony_configured,
        publication_from_payload,
    )

    values = [args.publication_generation_id] + [
        getattr(args, argument) for argument in PUBLICATION_BINDING_ARGUMENTS.values()
    ]
    ceremony_free = not any(str(value or "").strip() for value in values) or (
        args.publication_schema == FOTMOB_PUBLICATION_DISABLED_SCHEMA
    )
    if ceremony_free and not fotmob_ceremony_configured():
        return None
    return publication_from_payload(
        {
            "generation_id": args.publication_generation_id,
            "binding": {
                field: getattr(args, argument)
                for field, argument in PUBLICATION_BINDING_ARGUMENTS.items()
            },
        }
    )


def _attest_native_runtime(args, publication: Mapping[str, Any]) -> dict[str, Any]:
    """Re-attest mutable bind bytes immediately before the Bronze guard."""

    if (publication.get("binding") or {}).get("owner") == "shared":
        from utils.fotmob_publication import attest_fotmob_shared_runtime

        return attest_fotmob_shared_runtime(require_scheduled_owner=False)
    from utils.fotmob_publication import attest_fotmob_isolated_runtime

    scopes = [
        format_scope_token(competition_id, season)
        for competition_id, season in _parse_scopes(args.scope)
    ]
    source_refresh = getattr(args, "source_refresh_contract", None)
    return attest_fotmob_isolated_runtime(
        require_scheduled_owner=False,
        allow_kept_paused_writer=True,
        writer_identity={
            "component": "bronze_runner",
            "dag_id": os.environ.get("AIRFLOW_CTX_DAG_ID"),
            "run_id": os.environ.get("AIRFLOW_CTX_DAG_RUN_ID"),
            "mode": args.mode,
            "catalog_contract": args.catalog_contract,
            "scopes": scopes,
            "entities": sorted(_selected_native_entities(args)),
            "competition_limit": args.competition_limit,
            "season_limit": args.season_limit,
            "match_limit": args.match_limit,
            "team_limit": args.team_limit,
            "player_limit": args.player_limit,
            "max_requests": args.max_requests,
            "max_direct_mib": args.max_direct_mib,
            "max_proxy_mib": args.max_proxy_mib,
            "requests_per_minute": args.requests_per_minute,
            "max_attempts": args.max_attempts,
            "deadline": args.deadline,
            "next_build_id": args.next_build_id,
            "source_refresh_profile": (
                source_refresh.get("profile")
                if isinstance(source_refresh, Mapping)
                else None
            ),
            "source_refresh_targets_sha256": (
                source_refresh.get("sha256")
                if isinstance(source_refresh, Mapping)
                else None
            ),
            "source_refresh_target_count": (
                source_refresh.get("target_count")
                if isinstance(source_refresh, Mapping)
                else None
            ),
            "publication": dict(publication),
        },
    )


@contextmanager
def _writer_lock(environ: Mapping[str, str] | None = None) -> Iterator[Any]:
    """Hold a checked session lease for one repository write/flush."""

    with writer_lock(
        environ, key=_WRITER_LOCK_KEY,
        # TERM has a 30-second grace period. Diagnostic abort may take a free
        # lock, but cannot spend that period waiting behind another writer.
        wait_seconds=0.0 if _TERM_REQUESTED else WRITER_LOCK_WAIT_SECONDS,
        poll_seconds=WRITER_LOCK_POLL_SECONDS,
    ) as authority:
        yield authority


@contextmanager
def _native_writer_fence(
    publication: Mapping[str, Any],
) -> Iterator[dict[str, Any]]:
    """Hold and verify the exact active ControlStore writer generation."""

    from scrapers.fbref.control import ControlStore
    from utils.fotmob_publication import FOTMOB_PUBLICATION_SOURCE

    generation_id = publication["generation_id"]
    with ControlStore.from_env().guard_publication_writer(
        generation_id,
        source=FOTMOB_PUBLICATION_SOURCE,
    ) as state:
        violations = []
        if not isinstance(state, Mapping):
            violations.append("ControlStore returned no generation state")
        else:
            if state.get("generation_id") != generation_id:
                violations.append("generation_id mismatch")
            if state.get("source") != FOTMOB_PUBLICATION_SOURCE:
                violations.append("source mismatch")
            if state.get("binding") != publication["binding"]:
                violations.append("binding mismatch")
            if str(state.get("status") or "").casefold() != "running":
                violations.append(f"status={state.get('status')!r}")
            if str(state.get("phase") or "").casefold() != "writing":
                violations.append(f"phase={state.get('phase')!r}")
            if not bool(state.get("active")):
                violations.append("publication lock is inactive")
        if violations:
            raise RuntimeError(
                "FotMob native writer fence rejected run: " + "; ".join(violations)
            )
        global _ACTIVE_PUBLICATION_GENERATION
        if _ACTIVE_PUBLICATION_GENERATION is not None:
            raise RuntimeError("FotMob native writer fence is already active")
        _ACTIVE_PUBLICATION_GENERATION = generation_id
        try:
            yield dict(state)
        finally:
            _ACTIVE_PUBLICATION_GENERATION = None


def _write_json_atomic(path: str, payload: dict[str, Any]) -> None:
    """Publish a report atomically so validators never observe partial JSON."""

    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(
        prefix=f".{destination.name}.",
        suffix=".tmp",
        dir=str(destination.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _safe_run_id(value: str | None) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value or "")).strip("._") or "run"


def _parse_scopes(values: Iterable[str]) -> tuple[tuple[int, str], ...]:
    """Parse repeatable/comma-separated exact ``competition_id=season`` scopes."""

    try:
        groups = tuple(values)
        # The BashOperator hands the optional default through JSON as one
        # empty string. Normalize only that sentinel before the strict codec;
        # an empty item anywhere else is malformed scope input.
        if groups == ("",):
            return ()
        return parse_scope_groups(groups)
    except ValueError as exc:
        raise ValueError(f"invalid --scope: {exc}") from exc


def _scope_groups_from_environment() -> list[str]:
    """Decode the DAG's shell-safe exact scope handoff, if configured."""

    raw = os.environ.get(FOTMOB_SCOPE_JSON_ENV)
    if raw is None:
        return []
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{FOTMOB_SCOPE_JSON_ENV} must contain JSON") from exc
    if isinstance(value, str):
        return [value]
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return value
    raise ValueError(f"{FOTMOB_SCOPE_JSON_ENV} must contain a string or string list")


def _source_refresh_artifact_path() -> Path:
    return (
        Path(__file__).resolve().parents[2]
        / "configs/fotmob/issue-930-player-source-refresh.json"
    )


def _load_source_refresh_contract(args) -> dict[str, Any] | None:
    profile = str(getattr(args, "source_refresh_profile", "") or "").strip()
    supplied_sha = (
        str(getattr(args, "source_refresh_targets_sha256", "") or "").strip().casefold()
    )
    if not profile and not supplied_sha:
        return None
    from scrapers.fotmob.source_refresh import (
        PLAYER_SOURCE_REFRESH_PROFILE,
        load_player_source_refresh_contract,
    )

    if profile != PLAYER_SOURCE_REFRESH_PROFILE:
        raise ValueError("unknown FotMob source-refresh profile")
    contract = load_player_source_refresh_contract(_source_refresh_artifact_path())
    if supplied_sha != contract["sha256"]:
        raise ValueError("source-refresh target SHA differs from reviewed artifact")
    return contract


def _selected_native_entities(args) -> frozenset[str]:
    if getattr(args, "source_refresh_contract", None) is not None:
        return frozenset({"players"})
    if getattr(args, "mode", None) == HEATMAP_COLLECTOR_MODE:
        selected = {
            item.strip().lower()
            for item in str(args.entities or "").split(",")
            if item.strip()
        }
        if selected != set(HEATMAP_COLLECTOR_ENTITIES):
            raise ValueError("heatmap collector entities must be exactly heatmaps")
        return frozenset(HEATMAP_COLLECTOR_ENTITIES)
    entities = _parse_native_entities(args.entities)
    # Waves never collect cards (#1297). Backfill keeps them: the #930 coordinator
    # contract still lists players; orchestrated backfill profiles omit them.
    if args.mode in {"daily", "refresh"} and "players" in entities:
        raise ValueError("network waves cannot collect players; use the player collector")
    return entities


def _parse_native_entities(value: str) -> frozenset[str]:
    selected = {
        item.strip().lower() for item in str(value or "").split(",") if item.strip()
    }
    if not selected:
        return DEFAULT_NATIVE_ENTITIES
    unknown = sorted(selected - NATIVE_ENTITIES)
    if unknown:
        raise ValueError(
            f"unknown native entities: {', '.join(unknown)}; expected one of "
            f"{', '.join(sorted(NATIVE_ENTITIES))}"
        )
    if "players" in selected:
        # Player identities come from observed team squads. Fetching players
        # without teams would silently turn the requested entity into a no-op.
        selected.add("teams")
    return frozenset(selected)


def _outstanding_targets(operation) -> int:
    """Return requested targets without an explicit terminal disposition."""

    intentional_not_available = min(
        int(operation.not_available),
        int(operation.metadata.get("intentional_not_available") or 0),
    )
    resolved = (
        int(operation.succeeded) + int(operation.skipped) + intentional_not_available
    )
    return max(0, int(operation.attempted) - resolved)


def _player_replay_missing_raw_ids(operation) -> tuple[int, ...] | None:
    """Return typed missing IDs only when they explain the whole operation."""

    raw_ids = operation.metadata.get("missing_raw_player_ids")
    outcomes = operation.metadata.get("terminal_outcomes")
    if (
        not isinstance(raw_ids, list)
        or not raw_ids
        or any(type(value) is not int or value <= 0 for value in raw_ids)
        or raw_ids != sorted(set(raw_ids))
        or not isinstance(outcomes, list)
        or len(outcomes) != int(operation.attempted)
        or operation.retryable
        or operation.terminal
        or int(operation.skipped) != 0
        or int(operation.review_required) != 0
    ):
        return None
    outcome_by_id: dict[int, str] = {}
    for item in outcomes:
        if (
            not isinstance(item, Mapping)
            or set(item) != {"player_id", "status"}
            or type(item.get("player_id")) is not int
            or int(item["player_id"]) <= 0
            or item["player_id"] in outcome_by_id
            or item.get("status")
            not in {"success", "not_available", "missing_raw_input"}
        ):
            return None
        outcome_by_id[int(item["player_id"])] = str(item["status"])
    missing_ids = tuple(raw_ids)
    if sorted(
        player_id
        for player_id, status in outcome_by_id.items()
        if status == "missing_raw_input"
    ) != list(missing_ids):
        return None
    status_counts = {status: sum(1 for value in outcome_by_id.values() if value == status)
                     for status in ("success", "not_available", "missing_raw_input")}
    if (
        int(operation.succeeded) != status_counts["success"]
        or int(operation.not_available) != status_counts["not_available"]
        or int(operation.metadata.get("intentional_not_available") or 0)
        != status_counts["not_available"]
    ):
        return None
    expected_errors = sorted(
        f"player {player_id}: {_MISSING_PLAYER_RAW_ERROR}" for player_id in missing_ids
    )
    if sorted(operation.errors) != expected_errors:
        return None
    if int(operation.succeeded) + int(operation.not_available) + len(
        missing_ids
    ) != int(operation.attempted):
        return None
    return missing_ids


def _replay_missing_raw_evidence(
    *,
    operations: list[Any],
    work_plan: Any,
    planned_scopes: list[str],
    completed_scopes: list[str],
    gap_entries: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Emit evidence only when missing player raw is the sole replay failure."""

    if not gap_entries:
        return None
    gap_scopes = [str(entry["scope"]) for entry in gap_entries]
    if (
        len(gap_scopes) != len(set(gap_scopes))
        or len(planned_scopes) != len(set(planned_scopes))
        or len(completed_scopes) != len(set(completed_scopes))
        or set(completed_scopes).intersection(gap_scopes)
        or set(completed_scopes).union(gap_scopes) != set(planned_scopes)
        or len(completed_scopes) + len(gap_scopes) != len(planned_scopes)
        or int(work_plan.attempted) != len(planned_scopes)
        or int(work_plan.succeeded) != len(completed_scopes)
        or int(work_plan.skipped) != 0
        or work_plan.errors
        or work_plan.terminal
        or work_plan.retryable
        != [str(entry["work_plan_retryable"]) for entry in gap_entries]
        or work_plan.metadata.get("incomplete_scopes")
        != [
            {"scope": entry["scope"], "outstanding": entry["outstanding"]}
            for entry in gap_entries
        ]
    ):
        return None

    allowed_failures = {id(work_plan)}
    missing_player_ids: set[int] = set()
    for entry in gap_entries:
        operation = entry["player_operation"]
        typed_ids = _player_replay_missing_raw_ids(operation)
        if typed_ids is None or list(typed_ids) != entry["missing_player_ids"]:
            return None
        allowed_failures.add(id(operation))
        missing_player_ids.update(typed_ids)
    if any(
        not operation.ok and id(operation) not in allowed_failures
        for operation in operations
    ):
        return None
    return {
        "schema": REPLAY_MISSING_INPUT_SCHEMA,
        "failure_class": "missing_player_raw_inputs_only",
        "missing_player_ids": sorted(missing_player_ids),
        "affected_scopes": sorted(gap_scopes),
    }


def _identity_hash(values: Iterable[Any]) -> str:
    material = "\0".join(sorted(str(value) for value in values)).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _catalog_decision_payload(evidence) -> dict[str, Any]:
    payload = asdict(evidence)
    for field in ("probe_status", "decision"):
        value = payload.get(field)
        payload[field] = getattr(value, "value", value)
    for field in ("next_probe_at", "observed_at"):
        value = payload.get(field)
        payload[field] = value.isoformat() if isinstance(value, datetime) else value
    return payload


def _match_kickoff(value: Any) -> datetime | None:
    """Время начала матча источника как наивный UTC, либо None."""

    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _naive_utc(value: datetime) -> datetime:
    """Normalize a repository timestamp to the runner's naive-UTC clock."""

    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _match_is_settled(match: Mapping[str, Any]) -> bool:
    """Матч, за которым больше не надо возвращаться.

    `postponed` и `awarded` парсер сохраняет наравне с `finished`/`cancelled`
    (`scrapers/fotmob/parsers.py:143-146`), и без них прошедший перенесённый или
    присуждённый матч навсегда остаётся «обязательством»: скоуп получал бы
    короткий срок бесконечно.

    Про `awarded` — замер 20.08 по `bronze.fotmob_matches_current`: присуждённых
    матчей 169, и у ВСЕХ 169 стоит ещё и `finished`, то есть сегодня такой матч
    и без этой ветки закрывается по `finished`. Статус добавлен не как лечение
    живого зависания, а потому что порядок выставления флагов у источника нам не
    подконтролен: присуждение раньше отметки о завершении дало бы вечный
    двухчасовой опрос.
    """

    return bool(
        match.get("finished")
        or match.get("cancelled")
        or match.get("postponed")
        or match.get("awarded")
    )


def _schedule_cooldown(matches: Iterable[Mapping[str, Any]], now: datetime) -> timedelta:
    """Через сколько вернуться к расписанию сезона.

    Считается по СВЕЖЕРАЗОБРАННОМУ расписанию, а не по числу недокачанных
    карточек: `source_missing_matches` входит в само условие успеха скоупа
    (`scope_ok`), поэтому в ветке успеха он тождественно ноль, и признак оттуда
    был бы всегда ложным — правка получилась бы «зелёной, но пустой».

    Три случая, и средний — главный:

    * матч уже начался и не закрыт — обязательство висит прямо сейчас,
      возвращаемся ближайшим раном;
    * ближайший матч ещё впереди — возвращаемся вскоре ПОСЛЕ него. Только это
      и лечит корень #1193: обход, случившийся утром, видит вечерний матч ещё
      будущим, и при фиксированных 48 часах никто не пришёл бы за его флагом
      двое суток;
    * впереди ничего нет — обычный долгий срок.

    Матч без разбираемого времени начала обязательством не считается: иначе
    мусорное поле держало бы скоуп на коротком сроке вечно.
    """

    earliest_future: datetime | None = None
    for match in matches:
        if _match_is_settled(match):
            continue
        kickoff = _match_kickoff(match.get("utc_time"))
        if kickoff is None:
            continue
        if kickoff <= now:
            return CURRENT_SCOPE_OBLIGATION_COOLDOWN
        if earliest_future is None or kickoff < earliest_future:
            earliest_future = kickoff
    if earliest_future is None:
        return CURRENT_SCOPE_COOLDOWN
    # Пол здесь не нужен: у будущего матча `kickoff > now`, поэтому срок заведомо
    # больше запаса на доигрывание.
    return min(CURRENT_SCOPE_COOLDOWN, earliest_future + MATCH_SETTLE_MARGIN - now)


def _match_refresh_cooldown(matches, service, now):
    due = [service.match_refresh_state(match, now).next_due for match in matches]
    return min(
        (max(timedelta(minutes=1), value - now) for value in due if value is not None),
        default=CURRENT_SCOPE_COOLDOWN,
    )


def _unconfirmed_gap_matches(
    matches: Iterable[Mapping[str, Any]],
    repository: Any,
    now: datetime,
    run_id: str,
) -> list[str]:
    """Матчи скоупа, чья дыра источника ещё не подтверждена (#1450).

    Дыра — «данных нет» (`not_available`/`source_data_not_found`) без единого
    успеха. Подтверждена — два разных рана с разбросом `completed_at` не меньше
    двух часов или три разных рана. Пока не подтверждена и с начала матча не
    прошло трое суток, скоуп возвращается на коротком сроке, а не через 48 ч.
    Считаем по `run_id`/`completed_at`: `fetched_at` при 304 наследуется из кэша.

    Потолок ограничивает КОРОТКИЕ ВОЗВРАТЫ СКОУПА — не больше трёх на матч-кандидат,
    пока он не подтверждён и моложе 72 ч, — а не запросы на матч. При каждом
    коротком возврате `sync_match_payloads` (service.py:2487) переспрашивает все
    матчи скоупа без успешных деталей, включая уже подтверждённые дыры. Верхняя
    граница цены: не больше трёх лишних `matchDetails` на каждую подтверждённую
    дыру того же скоупа в расчёте на один матч-кандидат (за 72 ч от его начала);
    несколько кандидатов в одном скоупе эти возвраты складывают.

    Кандидат назначает короткий возврат, только если сам получил «данных нет» в
    ЭТОМ ране (`run_id`): иначе матч, отрезанный бюджетом или `--match-limit`,
    возвращал бы скоуп каждые 2 ч, не набирая попыток, и потолок не держался бы.
    Каждый короткий возврат тем самым оплачен новой попыткой кандидата.
    """

    candidates = set()
    for match in matches:
        kickoff = _match_kickoff(match.get("utc_time"))
        if (
            match.get("finished")
            and match.get("match_id") is not None
            and kickoff is not None
            and kickoff + SOURCE_GAP_RETRY_WINDOW > now
        ):
            candidates.add(str(match.get("match_id")))
    if not candidates:
        return []
    runs: dict[str, set[str]] = {}
    times: dict[str, list[datetime]] = {}
    succeeded: set[str] = set()
    for row in repository.entity_attempt_rows("match", candidates):
        entity_id = str(row.get("entity_id"))
        status = str(row.get("status"))
        if status in {"success", "not_modified"}:
            succeeded.add(entity_id)
        elif status == "not_available" and row.get("error_code") == "source_data_not_found":
            runs.setdefault(entity_id, set()).add(str(row.get("run_id")))
            completed = row.get("completed_at")
            if isinstance(completed, str):
                completed = datetime.fromisoformat(completed)
            if isinstance(completed, datetime):
                if completed.tzinfo is not None:
                    completed = completed.astimezone(timezone.utc).replace(tzinfo=None)
                times.setdefault(entity_id, []).append(completed)
    unconfirmed = []
    for entity_id, run_ids in runs.items():
        if entity_id in succeeded or str(run_id) not in run_ids:
            continue
        seen = times.get(entity_id) or [now]
        spread = max(seen) - min(seen)
        if len(run_ids) < 2 or (
            len(run_ids) < SOURCE_GAP_MAX_ATTEMPTS
            and spread < SOURCE_GAP_CONFIRM_SPREAD
        ):
            unconfirmed.append(entity_id)
    return sorted(unconfirmed)


def _bundle_debt_counts(
    bundles: Iterable[Any],
    repository: Any,
    now: datetime,
) -> dict[tuple[int, str], int]:
    """Shared debt calculation over an iterable of optional bundles."""

    if not getattr(repository, "manifest_index_loaded", False):
        logger.warning(
            "FotMob debt queue: manifest index is not preloaded, "
            "scope debt is skipped"
        )
        return {}
    from scrapers.fotmob.transport import canonicalize_target

    counts: dict[tuple[int, str], int] = {}
    for bundle in bundles:
        if bundle is None:
            continue
        identity = tuple(bundle.scope.identity[:2])
        counts[identity] = 0
        for match in bundle.matches:
            if match_refresh(match, None, now).kind != "primary":
                continue
            target = canonicalize_target("matchDetails", {"matchId": str(match.get("match_id"))})
            observed = source_observed_at(repository.latest_match_source(target.target_key))
            if match_refresh(match, observed, now).kind == "primary":
                counts[identity] += 1
    return counts


def _scope_debt_counts(
    discovery_results: Iterable[Any],
    repository: Any,
    now: datetime,
) -> dict[tuple[int, str], int]:
    """Сколько у каждого скоупа сыгранных матчей без собранной карточки.

    Считается бесплатно: расписание выбранного сезона discovery уже скачала, а
    индекс манифеста сервис предзагрузил одним запросом в конструкторе
    (`scrapers/fotmob/service.py:583-587`), поэтому `latest_success` — это
    словарный lookup. Без предзагруженного индекса 135 тыс. lookup'ов
    превратились бы в 135 тыс. запросов к Trino, поэтому гейт обязателен.
    """

    return _bundle_debt_counts(
        (
            getattr(discovered, "selected_bundle", None)
            for discovered in discovery_results
        ),
        repository,
        now,
    )


def _scope_attempt_payload(state, *, plan_signature: str | None = None) -> dict[str, Any]:
    # Отчёт — доказательство о КОНТРАКТЕ, поэтому наружу идёт контрактная
    # подпись рана; журнальная подпись, под которой состояние лежит в манифесте,
    # остаётся внутренней деталью планировщика.
    return {
        "competition_id": state.competition_id,
        "source_season_key": state.source_season_key,
        "plan_signature": plan_signature or state.plan_signature,
        "attempt_count": state.attempt_count,
        "last_attempt_at": state.last_attempt_at.replace(
            tzinfo=timezone.utc
        ).isoformat(),
        "next_retry_at": (
            state.next_retry_at.replace(tzinfo=timezone.utc).isoformat()
            if state.next_retry_at is not None
            else None
        ),
        "outcome": state.outcome,
        "reason": state.reason,
        "attempt_identities": list(state.attempt_identities),
    }


def _scope_retry_due(attempt_count: int, observed_at: datetime) -> datetime:
    delays = (timedelta(minutes=15), timedelta(hours=1), timedelta(hours=6), timedelta(hours=24))
    return observed_at + delays[min(max(int(attempt_count), 1), len(delays)) - 1]


def _season_server_error_status(scope_operations) -> int | None:
    """HTTP 5xx источника на season bundle, либо None."""

    for operation in scope_operations:
        fetch = operation.metadata.get("season_fetch") or {}
        if (
            operation.entity in {"season_bundle", "season_bundle_dependency"}
            and fetch.get("outcome") == "retryable_failure"
            and isinstance(fetch.get("http_status"), int)
            and 500 <= fetch["http_status"] <= 599
        ):
            return fetch["http_status"]
    return None


def _source_server_error_reason(scope_key: str, http_status: int, streak: int) -> str:
    return (
        f"{_SOURCE_SERVER_ERROR_REASON}: {scope_key}; "
        f"HTTP {http_status}; streak={streak}"
    )


def _consecutive_source_server_errors(previous, scope_key: str) -> int:
    """Номер подряд идущей ошибки season bundle, включая текущую.

    Журнал хранит только последнюю попытку, поэтому номер предыдущей ошибки
    читается из её причины (`streak=N`), а не из attempt_count: тот считает и
    прошлые успехи. До #2697 отказ записывался общей причиной «scope …
    incomplete»; для такой цепочки номер оценивается по числу её попыток —
    иначе уже отказанные сезоны после доставки начали бы отсчёт заново.
    """

    if previous is None or previous.outcome != "retryable":
        return 1
    streak = re.search(
        rf"^{re.escape(_SOURCE_SERVER_ERROR_REASON)}: {re.escape(scope_key)}; "
        r"HTTP \d{3}; streak=(\d+)$",
        previous.reason,
    )
    if streak is not None:
        return int(streak.group(1)) + 1
    if previous.reason.startswith(f"scope {scope_key} incomplete; outstanding="):
        return len(set(previous.attempt_identities)) + 1
    return 1


def _source_server_error_retry_due(
    streak: int, attempt_count: int, observed_at: datetime
) -> datetime:
    """До отложения — общая лестница повтора, дальше — редкие перепроверки."""

    if streak < _SOURCE_SERVER_ERROR_PARK_AFTER:
        return _scope_retry_due(attempt_count + 1, observed_at)
    index = min(
        streak - _SOURCE_SERVER_ERROR_PARK_AFTER, len(_SOURCE_SERVER_ERROR_DELAYS) - 1
    )
    return observed_at + _SOURCE_SERVER_ERROR_DELAYS[index]


def _is_parked_source_error(previous, scope_key: str, scope_operations) -> bool:
    """Отложенный источник снова отказал на плановой перепроверке сезона."""

    if _season_server_error_status(scope_operations) is None:
        return False
    return (
        _consecutive_source_server_errors(previous, scope_key)
        >= _SOURCE_SERVER_ERROR_PARK_AFTER
    )


def _is_budget_deferral_error(value: Any) -> bool:
    text = str(value).casefold()
    return "budget" in text and ("request" in text or "byte" in text)


def _wave_metrics_line(payload: Mapping[str, Any], rc: Any = None) -> str:
    """Одна greppable строка с числами волны.

    Разбор волны сегодня требует SQL по метабазе или jq по гигабайтному логу:
    цвет рана виден, а «сколько запланировано, сколько осталось в очереди,
    сколько закрыто» — нет. Строка чисто вычисляемая и никогда не бросает:
    отсутствующее поле отчёта печатается как ``n/a``.
    """

    def _mapping(value: Any) -> Mapping[str, Any]:
        return value if isinstance(value, Mapping) else {}

    def _count(value: Any) -> Any:
        # Отсутствующий список — «неизвестно», а не «ноль» (см. _outcome ниже).
        return len(value) if isinstance(value, list) else None

    def _total(value: Any) -> Any:
        mapping = _mapping(value)
        if not mapping:
            return None
        try:
            return sum(int(item) for item in mapping.values())
        except (TypeError, ValueError):
            return None

    selection = _mapping(payload.get("selection"))
    work_plan: Mapping[str, Any] = {}
    operations = payload.get("operations")
    if isinstance(operations, list):
        for operation in operations:
            if (
                isinstance(operation, Mapping)
                and operation.get("entity") == "season_work_plan"
            ):
                work_plan = operation
    metadata = _mapping(work_plan.get("metadata"))
    raw_outcomes = selection.get("scope_outcome_counts")
    outcomes = raw_outcomes if isinstance(raw_outcomes, Mapping) else None

    def _outcome(name: str) -> Any:
        # Отсутствующий блок исходов — это «неизвестно», а не «ноль»: нули на
        # усечённом отчёте читались бы как доказанное отсутствие работы.
        return None if outcomes is None else outcomes.get(name, 0)
    transport = _mapping(payload.get("transport"))
    budget = _mapping(payload.get("budget"))
    max_requests = budget.get("max_requests")
    used_requests = budget.get("requests")
    requests_left: Any = None
    if isinstance(max_requests, int) and isinstance(used_requests, int):
        requests_left = max_requests - used_requests
    fields = (
        ("mode", payload.get("mode")),
        ("lane", selection.get("scope_lane")),
        ("status", payload.get("status")),
        ("rc", rc),
        ("planned", selection.get("planned_scope_count")),
        ("obligation", metadata.get("obligation_scopes")),
        ("already_complete", metadata.get("already_complete_scopes")),
        ("pending", metadata.get("pending_candidate_scopes")),
        ("success", _outcome("success")),
        ("source_gap", _outcome("source_gap")),
        ("retryable", _outcome("retryable")),
        ("terminal", _outcome("terminal")),
        ("deferred", _outcome("deferred")),
        ("rows_total", _total(payload.get("rows"))),
        ("requests", transport.get("attempts")),
        ("not_modified", transport.get("not_modified")),
        ("encoded_bytes", transport.get("encoded_bytes")),
        ("gap_candidate", _count(metadata.get("source_gap_candidate_scopes"))),
        ("source_parked", _count(metadata.get("source_parked_scopes"))),
        ("calendar_unavailable", _count(selection.get("calendar_unavailable_scopes"))),
        ("lane_idle_h", metadata.get("lane_idle_hours")),
        ("budget_requests_left", requests_left),
    )
    return " ".join(
        f"{key}={'n/a' if value is None else value}" for key, value in fields
    )


def _native_output_payload(report) -> dict[str, Any]:
    payload = report.as_dict()
    tables: list[str] = []
    rows: dict[str, int] = {}
    errors: list[str] = []
    for operation in report.operations:
        tables.extend(operation.tables)
        primary_key = NATIVE_PRIMARY_COUNTS.get(operation.entity)
        primary_count = (
            operation.counts.get(primary_key, operation.succeeded)
            if primary_key
            else operation.succeeded
        )
        rows[operation.entity] = rows.get(operation.entity, 0) + int(primary_count)
        errors.extend(operation.errors)
        errors.extend(f"retryable: {item}" for item in operation.retryable)
        errors.extend(f"terminal: {item}" for item in operation.terminal)
    payload.update(
        {
            # Additive compatibility for existing validators/report readers.
            "tables": list(dict.fromkeys(tables)),
            "rows": rows,
            "errors": errors,
            "complete": report.status == "success",
        }
    )
    return payload


# Buffered repository of the running native service. finish() is the normal
# flush point, but an exception escaping _run_native (or the driver's SIGTERM
# at unit timeout) would otherwise drop up to batch_size-1 already-paid-for
# targets; main() salvage-flushes through this handle before reporting failure.
_ACTIVE_NATIVE_SERVICE = None
_TERM_REQUESTED = False


def _deactivate_native_service(service=None) -> None:
    """Clear the signal/salvage handle and release transport resources."""

    global _ACTIVE_NATIVE_SERVICE
    target = service if service is not None else _ACTIVE_NATIVE_SERVICE
    if service is None or _ACTIVE_NATIVE_SERVICE is service:
        _ACTIVE_NATIVE_SERVICE = None
    if target is not None:
        closer = getattr(target, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:
                pass


def _salvage_flush() -> None:
    """Best-effort durability for buffered commits on an abnormal exit."""

    service = _ACTIVE_NATIVE_SERVICE
    if service is None:
        return
    try:
        # Аварийный слив не ждёт охлаждение N1/N2: ран уже падает, а отчёт
        # нужен до systemd KILL (+30s после TERM).
        tables = service.repository.flush(respect_min_interval=False)
        if tables:
            logger.warning("salvage flush persisted buffered commits: %s", tables)
    except Exception:
        logger.exception("salvage flush after runner failure also failed")


def _shared_rpm_ceiling(environ: Mapping[str, str] | None = None) -> float:
    """Потолок общего лимитера; ``0`` выключает его (офлайн-реплей и тесты)."""

    env = os.environ if environ is None else environ
    raw = str(env.get(FOTMOB_SHARED_RPM_ENV, "")).strip()
    if not raw:
        return FOTMOB_SHARED_RPM_CEILING
    return float(raw)


def _with_shared_rpm_ceiling(limiter, *, workers: int):
    """Надеть на локальный лимитер общий потолок источника.

    Локальный кап процесса не меняется и остаётся первым барьером: он режет
    почти все попытки, не обращаясь к базе.
    """

    rpm = _shared_rpm_ceiling()
    if rpm <= 0:
        logger.warning(
            "FotMob shared rpm ceiling disabled via %s — суммарная нагрузка "
            "на источник не ограничена",
            FOTMOB_SHARED_RPM_ENV,
        )
        return limiter

    from scrapers.fbref.control.store import resolve_control_db_uri
    from scrapers.fotmob.shared_rate_limiter import (
        CompositeRateLimiter,
        PgSharedRateLimiter,
    )


    shared = PgSharedRateLimiter(
        resolve_control_db_uri(os.environ),
        rpm=rpm,
    )
    return CompositeRateLimiter(limiter, shared)


def _build_native_service(args, run_id: str):
    """Construct production dependencies lazily for fast CLI/unit imports."""

    from scrapers.fotmob.planner import RunMode, TransportBudget
    from scrapers.fotmob.raw_store import FotMobRawStore
    from scrapers.fotmob.repository import FotMobRepository
    from scrapers.fotmob.service import FotMobIngestService
    from scrapers.fotmob.transport import FotMobTransport
    from scrapers.fotmob.trino_instrumentation import FotMobIcebergWriter
    from scrapers.fotmob.shared_rate_limiter import RefundableRateLimiter

    raw_store = (
        FotMobRawStore.from_uri(args.raw_store_uri)
        if args.raw_store_uri
        else FotMobRawStore.from_env(optional=False)
    )
    # RefundableRateLimiter — тот же token bucket, что и раньше, плюс возврат
    # токена, не пропущенного общим потолком (см. shared_rate_limiter).
    limiter = RefundableRateLimiter(
        max_requests=args.requests_per_minute,
        window_seconds=60,
        # Avoid an initial 30-request burst when several workers start.
        burst_size=max(1, args.workers),
    )
    limiter = _with_shared_rpm_ceiling(limiter, workers=args.workers)
    transport = FotMobTransport(
        raw_store=raw_store,
        max_attempts=args.max_attempts,
        # systemd sends KILL 30s after TERM.  A worker already inside requests
        # must return early enough for buffer reconciliation/reporting.
        timeout=(5.0, 20.0),
        rate_limiter=limiter,
    )
    # fotmob.com rejects unsigned /api/data/* requests since 2026-12-01 (#2514).
    transport.enable_request_signature()
    # fotmob.com answers /api/data/* without a browser-issued Turnstile pass
    # with 403 TURNSTILE_SILENT since 2026-12-15 (#2689).
    transport.enable_turnstile_pass()
    repository = FotMobRepository(
        # Тот же IcebergWriter, но соединение подписано полосой и раном:
        # без этого запросы обеих полос неотличимы в очереди Trino (#1284).
        writer=FotMobIcebergWriter(run_id=run_id),
        batch_size=args.commit_batch_size,
        max_buffered_rows=args.max_buffered_rows,
        write_guard=_writer_lock,
        # Офлайн-реплей не пишет в производство и не должен платить паузой
        # N1/N2; getattr закрывает узкие args-двойники без нового флага.
        min_flush_interval_s=(
            0.0
            if args.mode == "replay"
            else getattr(args, "min_flush_interval_s", 65.0)
        ),
    )
    budget = TransportBudget(
        max_requests=args.max_requests,
        max_direct_bytes=int(args.max_direct_mib * 1024 * 1024),
        max_proxy_bytes=int(args.max_proxy_mib * 1024 * 1024),
    )
    service_kwargs: dict[str, Any] = {
        "field_inventory_sample_rate": (
            1.0
            if args.mode == "replay"
            else getattr(args, "field_inventory_sample_rate", 0.01)
        ),
        "strict_unknown_paths": (
            True
            if args.mode == "replay"
            else bool(getattr(args, "strict_unknown_paths", False))
        ),
    }
    if args.mode == TRANSFER_MODE:
        service_kwargs["preload_target_types"] = (
            "all_leagues",
            "competition_profile",
            "transfers_page",
            "competition_completion",
        )
    elif args.mode == HEATMAP_COLLECTOR_MODE:
        service_kwargs["preload_target_types"] = (
            "match",
            "heatmap",
            "heatmap_identity",
        )
    service = FotMobIngestService(
        transport=transport,
        repository=repository,
        # ``refresh`` reuses DAILY service semantics (current-season focus,
        # 1-year transfer window).  See NATIVE_MODES.
        mode=RunMode(
            "daily"
            if args.mode
            in {"refresh", PLAYER_COLLECTOR_MODE, HEATMAP_COLLECTOR_MODE, TRANSFER_MODE}
            else args.mode
        ),
        budget=budget,
        run_id=run_id,
        max_workers=args.workers,
        **service_kwargs,
    )
    global _ACTIVE_NATIVE_SERVICE
    _ACTIVE_NATIVE_SERVICE = service
    return service, raw_store


def _run_transfers(args, service, started_at, operations, finish):
    """Independent daily obligation: catalogue/profiles and transfer pages only."""
    from scrapers.fotmob.catalog import CLASSIFIER_VERSION
    from scrapers.fotmob.catalog_contract import build_catalog_contract
    from scrapers.fotmob.planner import BudgetLedger, TransportBudget
    from scrapers.fotmob.repository import PARSER_VERSION
    from scrapers.fotmob.service import OperationResult

    cutoff = started_at.replace(hour=0, minute=0, second=0, microsecond=0)
    if started_at.hour >= 2 or args.deadline_at != cutoff + timedelta(hours=2):
        raise ValueError("transfers must run in the daily 00:00–02:00 UTC window")
    state = TransferState()
    reservation = state.reserve(started_at)
    plan = OperationResult("transfer_work_plan")
    operations.append(plan)
    if reservation is None:
        plan.retryable.append("daily transfer budget exhausted or reserved")
        rc, payload = finish()
        payload.update(read_transfer_status(datetime.now(timezone.utc)))
        return 1, payload
    service.ledger = BudgetLedger(
        TransportBudget(
            max_requests=reservation["requests"],
            max_direct_bytes=reservation["direct_bytes"],
            max_proxy_bytes=0,
        )
    )
    service.deadline_at = args.deadline_at
    initial_stats = service.transport.snapshot_stats()
    finalized = False
    try:
        catalog = service.discover_catalog()
        operations.append(catalog.operation)
        catalog_ids = sorted(
            item.competition.competition_id for item in catalog.classifications
        )
        by_id = {item.competition.competition_id: item for item in catalog.classifications}
        profiles = OperationResult("transfer_profile_validation")
        operations.append(profiles)
        # Validate included roots without discovering any season or child entities.
        # A failed included profile keeps the catalogue incomplete, even if its
        # classifier now says pending_probe and removes the id from this run's set.
        for competition_id, item in list(by_id.items()):
            if item.decision.value != "included":
                continue
            profiles.attempted += 1
            if competition_id in catalog.profile_payloads:
                profiles.succeeded += 1
                continue
            try:
                fetch = service._fetch("leagues", {"id": competition_id})
                classification, paths = service._revalidate_included_profile(item, fetch)
                profiles.tables.extend(paths)
                by_id[competition_id] = classification
                if (
                    not fetch.ok
                    or fetch.stale
                    or classification.decision.value in {"pending_probe", "review_required"}
                ):
                    profiles.errors.append(
                        f"competition {competition_id} fresh profile validation failed"
                    )
                else:
                    profiles.succeeded += 1
            except Exception as exc:
                profiles.errors.append(
                    f"competition {competition_id} profile: {type(exc).__name__}: {exc}"
                )
        included_ids = sorted(
            key for key, value in by_id.items() if value.decision.value == "included"
        )
        evidence = dict(service._catalog_evidence)
        catalog_complete = bool(
            catalog.discovery is not None
            and catalog.operation.ok
            and profiles.ok
            and included_ids
            and set(catalog_ids) == set(evidence)
            and not any(value.decision.value == "pending_probe" for value in by_id.values())
        )
        catalog_contract = None
        if catalog.discovery is not None and catalog.fetch is not None:
            catalog_contract = build_catalog_contract(
                catalog_batch_id=deterministic_target_batch_id_for_catalog(
                    service, catalog
                ),
                catalog_content_hash=catalog.fetch.content_hash,
                classifier_version=CLASSIFIER_VERSION,
                parser_version=PARSER_VERSION,
                entities=["transfers"],
                included_ids=included_ids,
                scopes=[],
                entity_policy={"transfer_policy": TRANSFER_POLICY},
            )
        if not catalog_complete:
            plan.errors.append("transfer catalog/profile validation incomplete")
        before = read_transfer_status(started_at)
        completion_times = before["completion_timestamps"]
        already_complete = set(before["completed_transfer_competition_ids"])
        candidates = sorted(
            set(included_ids) - already_complete,
            key=lambda competition_id: (
                completion_times.get(str(competition_id), ""),
                competition_id,
            ),
        )
        plan.attempted = len(candidates)
        journal_signature = transfer_journal_signature()
        completed = []
        deferrals = []
        for index, competition_id in enumerate(candidates if catalog_complete else []):
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            capacity = service.ledger.remaining_requests // max(
                1, service.transport.max_attempts
            )
            if (
                now >= args.deadline_at
                or capacity < 1
                or service.ledger.direct_bytes >= service.ledger.budget.max_direct_bytes
            ):
                reason = "deadline" if now >= args.deadline_at else "budget"
                deferred = candidates[index:]
                plan.skipped += len(deferred)
                plan.retryable.append(f"{reason} deferred {len(deferred)} transfer streams")
                deferrals.append(
                    {
                        "kind": reason,
                        "target_type": "transfer",
                        "targets": deferred,
                        "reason": f"{reason} deferred transfer",
                    }
                )
                break
            transfer = service.sync_transfers(
                competition_id,
                max_pages=min(args.transfer_max_pages, capacity),
                recent_only=True,
                resume_since=cutoff,
            )
            operations.append(transfer)
            hits = transfer.metadata.get("source_hits")
            observed = int(transfer.counts.get("events", 0))
            deficit = int(transfer.metadata.get("source_hits_deficit", 0))
            if not transfer.ok or hits is None or observed + deficit < hits:
                reason = transfer.metadata.get("deferred_reason")
                if (
                    reason in {"budget", "deadline"}
                    and (
                        hits is not None or reason == "deadline" and transfer.succeeded == 0
                    )
                    and not transfer.terminal
                    and all(
                        error.startswith("transfer pagination incomplete:")
                        for error in transfer.errors
                    )
                    and all("deadline reached" in retry for retry in transfer.retryable)
                ):
                    # A bounded partial stream retains its raw checkpoints. Its
                    # missing tail is a scheduling deferral, never a completion.
                    transfer.metadata["pagination_deferred_errors"] = list(transfer.errors)
                    transfer.errors.clear()
                    transfer.retryable = [f"{reason} deferred transfer pagination"]
                    deferrals.append(
                        {
                            "kind": reason,
                            "target_type": "transfer",
                            "targets": [competition_id],
                            "reason": f"{reason} deferred transfer pagination",
                        }
                    )
                plan.retryable.append(
                    f"competition {competition_id} transfer stream incomplete"
                )
                continue
            completion = OperationResult(
                "competition_completion",
                attempted=1,
                metadata={"competition_id": competition_id, "window": "1year"},
            )
            operations.append(completion)
            try:
                completion.tables.extend(
                    service.record_competition_completion(
                        competition_id,
                        plan_signature=journal_signature,
                        coverage={
                            "window": "1year",
                            "source_hits": hits,
                            "observed_events": observed,
                            "source_hits_deficit": deficit,
                        },
                        counts={"events": observed},
                    )
                )
                completion.succeeded = 1
                completion.counts["competitions"] = 1
                completed.append(competition_id)
                plan.succeeded += 1
            except Exception as exc:
                completion.errors.append(
                    f"competition {competition_id}: {type(exc).__name__}: {exc}"
                )
        rc, payload = finish()
        flushed = any(
            op.entity == "commit_flush" and op.ok and op.succeeded == 1 for op in operations
        )
        checked_at = datetime.fromisoformat(payload["completed_at"].replace("Z", "+00:00"))
        # No local freshness marker is allowed ahead of successful Bronze flush.
        if flushed:
            state.record_catalog(included_ids, checked_at, complete=catalog_complete)
            if completed:
                state.record_completions(completed, checked_at)
        stats = service.transport.snapshot_stats()
        state.finalize(
            reservation,
            requests=stats.attempts - initial_stats.attempts,
            direct_bytes=stats.direct_bytes - initial_stats.direct_bytes,
            proxy_bytes=stats.proxy_bytes - initial_stats.proxy_bytes,
        )
        finalized = True
    finally:
        if not finalized:
            stats = service.transport.snapshot_stats()
            state.finalize(
                reservation,
                requests=max(0, stats.attempts - initial_stats.attempts),
                direct_bytes=max(0, stats.direct_bytes - initial_stats.direct_bytes),
                proxy_bytes=max(0, stats.proxy_bytes - initial_stats.proxy_bytes),
            )
    status = read_transfer_status(checked_at)
    payload["family_summary"] = status["family_summary"]
    payload["daily_budget"] = status["daily_budget"]
    payload["transfer_status"] = status
    payload["selection"] = {
        "profile": TRANSFER_PROFILE,
        "entities": ["transfers"],
        "explicit_scopes": [],
        "competition_limit": 0,
        "season_limit": 0,
        "planned_scopes": [],
        "completed_scopes": [],
        "scope_attempts": [],
        "scope_lane": "current",
        "requests_per_minute": args.requests_per_minute,
        "scope_plan_signature": catalog_contract.plan_signature
        if catalog_contract
        else None,
        "transfer_plan_signature": catalog_contract.plan_signature
        if catalog_contract
        else None,
        "journal_transfer_plan_signature": journal_signature,
        "catalog_contract": catalog_contract.as_dict() if catalog_contract else None,
        "catalog_ids": catalog_ids,
        "catalog_decisions": [
            _catalog_decision_payload(evidence[key])
            for key in catalog_ids
            if key in evidence
        ],
        "completed_transfer_competition_ids": sorted(
            set(status["completed_transfer_competition_ids"]) & set(included_ids)
        ),
        "completion_timestamps": {
            key: value
            for key, value in status["completion_timestamps"].items()
            if int(key) in included_ids
        },
        "catalog_complete": catalog_complete and flushed,
        "catalog_checked_at": status["catalog_checked_at"],
        "flush_succeeded": flushed,
        "deferrals": deferrals,
    }
    if not status["daily_complete"] or not flushed:
        payload["complete"] = False
        payload["status"] = "partial_success" if rc == 0 else payload["status"]
    # Only explicit page/budget/deadline deferrals get a successful Airflow
    # outcome. Fetch/parse/commit errors and failed profile validation stay red.
    deferred_ids = {key for item in deferrals for key in item["targets"]}
    unfinished_ids = set(included_ids) - set(
        status["completed_transfer_competition_ids"]
    )
    if (
        payload.get("stop_reason") != "ban"
        and flushed
        and catalog_complete
        and unfinished_ids
        and unfinished_ids <= deferred_ids
        and not any(op.errors or op.terminal for op in operations)
        and all(
            not op.retryable
            or op is plan
            or op.entity == "transfer_events"
            and op.metadata.get("deferred_reason") in {"budget", "deadline"}
            for op in operations
        )
    ):
        payload["status"] = "partial_success"
        rc = 0
    return rc, payload


def deterministic_target_batch_id_for_catalog(service, catalog):
    from scrapers.fotmob.repository import deterministic_target_batch_id

    return deterministic_target_batch_id(
        observation_identity=service.run_id,
        target_key=catalog.fetch.target_key,
        content_hash=catalog.fetch.content_hash,
    )


def _log_wave_memory(repository, service, late_bundles, started_at, now=None):
    """Log the wave's memory and the size of its known owners.

    One cheap line (#2548): the wave's own view of what it holds, so a growth
    seen in production can be attributed to an owner.  Nothing here may fail
    the wave; a value the repository does not have is logged as ``n/a``.
    """

    def size(value):
        try:
            return len(value)
        except TypeError:
            return "n/a"

    try:
        with open("/proc/self/statm", "rb") as handle:
            rss_mib = round(
                int(handle.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 2**20
            )
    except (OSError, ValueError, IndexError):
        rss_mib = "n/a"
    if now is None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
    elapsed_s = max(0, int((now - started_at).total_seconds()))
    try:
        seen_keys = sum(len(keys) for keys in repository._seen_keys.values())
    except AttributeError:
        seen_keys = "n/a"
    logger.info(
        "FotMob wave memory: elapsed_s=%s rss_mib=%s manifest_index=%s "
        "match_source_index=%s match_source_shared=%s pending_rows=%s "
        "late_bundles=%s profile_fetches=%s submitted_datasets=%s seen_keys=%s",
        elapsed_s,
        rss_mib,
        size(getattr(repository, "_manifest_index", None)),
        size(getattr(repository, "_match_source_index", None)),
        getattr(repository, "match_source_shared", "n/a"),
        getattr(repository, "_pending_rows", "n/a"),
        size(late_bundles),
        size(getattr(service, "_catalog_profile_fetches", None)),
        size(getattr(repository, "_submitted_datasets", None)),
        seen_keys,
    )


def _run_native(args, *, service=None, raw_store=None) -> tuple[int, dict[str, Any]]:
    """Run source-native discovery and a deterministic, budgeted work plan."""
    with WaveStore() as wave_store:
        return _run_native_wave(
            args, service=service, raw_store=raw_store, wave_store=wave_store,
        )


def _run_native_wave(
    args, *, service=None, raw_store=None, wave_store,
) -> tuple[int, dict[str, Any]]:
    """Run source-native discovery and a deterministic, budgeted work plan."""

    # An empty publication id means a ceremony-free run: no guard is active
    # and none is required.
    if _ACTIVE_PUBLICATION_GENERATION != (
        getattr(args, "publication_generation_id", None) or None
    ):
        raise RuntimeError(
            "FotMob native service construction requires its exact active "
            "publication writer guard"
        )

    from scrapers.fotmob.planner import (
        MANDATORY_COMPETITION_IDS,
        SOURCE_GAP_REVIEW_AFTER,
        RunMode,
        ScopeLane,
        catalog_scope_obligation,
        deterministic_plan_signature,
        plan_seasons,
    )
    from scrapers.fotmob.catalog import CLASSIFIER_VERSION
    from scrapers.fotmob.catalog_contract import build_catalog_contract
    from scrapers.fotmob.repository import (
        PARSER_VERSION,
        deterministic_target_batch_id,
    )
    from scrapers.fotmob.service import OperationResult
    from scrapers.fotmob.transport import canonicalize_target

    _selected_native_entities(args)
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    run_id = args.run_id or (f"fotmob-{datetime.now(timezone.utc):%Y%m%dT%H%M%S.%fZ}")
    if service is None:
        service, raw_store = _build_native_service(args, run_id)
    global _ACTIVE_NATIVE_SERVICE
    _ACTIVE_NATIVE_SERVICE = service
    operations = []
    automatic_catalog = (
        getattr(args, "catalog_contract", "") == "fotmob-catalog-v1"
    )
    automatic_contract = None
    automatic_lane = None
    catalog_ids_evidence: list[int] = []
    catalog_decisions_evidence: list[dict[str, Any]] = []
    automatic_deferrals: list[dict[str, Any]] = []

    def add_automatic_deferral(
        *, kind: str, target_type: str, targets: Iterable[Any], reason: str
    ) -> None:
        if not automatic_catalog:
            return
        normalized_targets = list(targets)
        if not normalized_targets:
            return
        automatic_deferrals.append(
            {
                "kind": kind,
                "target_type": target_type,
                "targets": normalized_targets,
                "reason": reason,
            }
        )

    def finish() -> tuple[int, dict[str, Any]]:
        pause_flush = getattr(
            getattr(service, "transport", None), "flush_pending_pause", None
        )
        if pause_flush is not None:
            pause_operation = OperationResult("pause_flush", attempted=1)
            try:
                pause_flush()
                pause_operation.succeeded = 1
            except Exception as exc:
                pause_operation.errors.append(
                    f"pause flush: {type(exc).__name__}: {exc}"
                )
            operations.append(pause_operation)
        # Buffered commits are only durable once flushed. Every exit path of
        # this run — completion, budget cut, empty catalog — goes through
        # finish(), so the flush belongs here and its failure must turn the
        # run red instead of silently dropping targets.
        flush_operation = OperationResult("commit_flush", attempted=1)
        try:
            flush_operation.tables.extend(service.repository.flush())
            flush_operation.succeeded = 1
        except Exception as exc:
            flush_operation.errors.append(f"commit flush: {type(exc).__name__}: {exc}")
        operations.append(flush_operation)

        view_operation = OperationResult("current_views", attempted=1)
        try:
            views = service.repository.ensure_current_views()
            view_operation.succeeded = 1
            view_operation.tables.extend(views)
            view_operation.counts["views"] = len(views)
        except Exception as exc:
            view_operation.errors.append(
                f"current view refresh: {type(exc).__name__}: {exc}"
            )
        operations.append(view_operation)
        report = service.report(operations, started_at)
        payload = _native_output_payload(report)
        # ``refresh`` runs on DAILY service semantics, so the report would echo
        # "daily"; restore the caller's mode so the DAG routes it to the
        # best-effort (non-daily-contract) validation path.
        payload["mode"] = args.mode
        _deactivate_native_service(service)
        return (0 if report.ok else 1), payload

    if args.mode == TRANSFER_MODE:
        return _run_transfers(args, service, started_at, operations, finish)

    source_refresh = getattr(args, "source_refresh_contract", None)
    if args.mode == PLAYER_COLLECTOR_MODE:
        service.deadline_at = getattr(args, "deadline_at", None)
        raw_player_ids = service.repository.missing_current_squad_player_ids(
            args.player_limit
        )
        player_ids = list(normalize_player_collector_ids(raw_player_ids))
        if player_ids != raw_player_ids or len(player_ids) > args.player_limit:
            raise RuntimeError("player collector repository selection is not canonical")
        player_operation = service.sync_player_snapshots(
            player_ids,
            # A manifest success without its typed snapshot is exactly the gap
            # this collector repairs. The anti-join prevents refreshing any
            # identity that already has a card row.
            force_refresh=True,
            repair_missing_snapshot=True,
            capture_terminal_outcomes=True,
        )
        operations.append(player_operation)
        raw_outcomes = player_operation.metadata.get("terminal_outcomes")
        deadline_deferred = (
            getattr(args, "deadline_at", None) is not None
            and player_operation.metadata.get("deferred_reason") == "deadline"
        )
        allowed_statuses = (
            {"success", "not_available", "deferred"}
            if deadline_deferred
            else {"success", "not_available"}
        )
        valid_outcomes = (
            isinstance(raw_outcomes, list)
            and len(raw_outcomes) == len(player_ids)
            and all(
                isinstance(item, Mapping)
                and set(item) == {"player_id", "status"}
                and type(item.get("player_id")) is int
                and item.get("status") in allowed_statuses
                for item in raw_outcomes
            )
        )
        target_outcomes = list(raw_outcomes) if valid_outcomes else []
        outcome_ids = (
            [int(item["player_id"]) for item in target_outcomes]
            if valid_outcomes
            else []
        )
        contract_operation = OperationResult(
            "player_collector_contract",
            attempted=len(player_ids),
            metadata={
                "profile": PLAYER_COLLECTOR_PROFILE,
                "player_ids_sha256": player_collector_ids_sha256(player_ids),
                "target_outcomes": target_outcomes,
            },
        )
        unavailable = sum(
            item["status"] == "not_available" for item in target_outcomes
        )
        deferred = sum(
            item["status"] == "deferred" for item in target_outcomes
        )
        deferred_meta = int(
            player_operation.metadata.get("deferred_by_deadline") or 0
        )
        if (
            not valid_outcomes
            or outcome_ids != player_ids
            or player_operation.attempted != len(player_ids)
            or player_operation.succeeded
            + player_operation.not_available
            + deferred
            != len(player_ids)
            or player_operation.not_available != unavailable
            or deferred_meta != deferred
            or player_operation.skipped != 0
            or player_operation.metadata.get("typed_snapshot_writes")
            != player_operation.succeeded
        ):
            contract_operation.errors.append(
                "player collector did not produce one terminal outcome per target"
            )
        else:
            contract_operation.succeeded = len(player_ids)
            contract_operation.counts["terminal_targets"] = len(player_ids)
        operations.append(contract_operation)
        rc, payload = finish()
        selection_payload = {
            "profile": PLAYER_COLLECTOR_PROFILE,
            "entities": list(PLAYER_COLLECTOR_ENTITIES),
            "explicit_scopes": [],
            "competition_limit": 0,
            "season_limit": 0,
            "planned_scopes": [],
            "completed_scopes": [],
            "completed_transfer_competition_ids": [],
            "requests_per_minute": args.requests_per_minute,
            "scope_plan_signature": player_collector_plan_signature(player_ids),
            "player_collector": {
                "profile": PLAYER_COLLECTOR_PROFILE,
                "player_ids": player_ids,
                "player_count": len(player_ids),
                "player_ids_sha256": player_collector_ids_sha256(player_ids),
                "player_limit": args.player_limit,
            },
            "target_outcomes": target_outcomes,
        }
        if deferred > 0 and deadline_deferred:
            selection_payload["deferred_reason"] = "deadline"
            selection_payload["deferred_count"] = deferred
            if rc == 0 and payload.get("stop_reason") != "ban":
                payload["status"] = "partial_success"
                payload["complete"] = False
        payload["selection"] = selection_payload
        return rc, payload

    if args.mode == HEATMAP_COLLECTOR_MODE:
        service.deadline_at = getattr(args, "deadline_at", None)
        raw_matches = service.repository.missing_heatmap_matches(args.match_limit)
        matches = list(normalize_heatmap_collector_matches(raw_matches))
        if matches != raw_matches or len(matches) > args.match_limit:
            raise RuntimeError("heatmap collector repository selection is not canonical")
        match_ids = [int(item["match_id"]) for item in matches]
        heatmap_operation = service.sync_heatmap_backfill(
            matches,
            record_url_missing=True,
            capture_terminal_outcomes=True,
        )
        operations.append(heatmap_operation)
        raw_outcomes = heatmap_operation.metadata.get("terminal_outcomes")
        deferred_reason = str(
            heatmap_operation.metadata.get("deferred_reason") or ""
        ).strip()
        is_deferred = deferred_reason in {"deadline", "budget_exhausted"}
        allowed_statuses = (
            {"success", "not_available", "deferred"}
            if is_deferred
            else {"success", "not_available"}
        )
        valid_outcomes = (
            isinstance(raw_outcomes, list)
            and len(raw_outcomes) == len(matches)
            and all(
                isinstance(item, Mapping)
                and set(item) == {"match_id", "status"}
                and type(item.get("match_id")) is int
                and item.get("status") in allowed_statuses
                for item in raw_outcomes
            )
        )
        target_outcomes = list(raw_outcomes) if valid_outcomes else []
        outcome_ids = (
            [int(item["match_id"]) for item in target_outcomes]
            if valid_outcomes
            else []
        )
        matches_sha256 = heatmap_collector_matches_sha256(matches)
        contract_operation = OperationResult(
            "heatmap_collector_contract",
            attempted=len(matches),
            metadata={
                "profile": HEATMAP_COLLECTOR_PROFILE,
                "matches_sha256": matches_sha256,
                "target_outcomes": target_outcomes,
            },
        )
        unavailable = sum(
            item["status"] == "not_available" for item in target_outcomes
        )
        deferred = sum(
            item["status"] == "deferred" for item in target_outcomes
        )
        deferred_meta = int(
            heatmap_operation.metadata.get("deferred_by_deadline") or 0
        ) + int(heatmap_operation.metadata.get("deferred_by_budget") or 0)
        typed_asset_writes = heatmap_operation.metadata.get("typed_asset_writes")
        backfill_summary = heatmap_operation.metadata.get("backfill_summary") or {}
        identity_repaired = int(backfill_summary.get("identity_repaired") or 0)
        skipped_terminal_success = int(
            backfill_summary.get("skipped_terminal_success") or 0
        )
        if (
            not valid_outcomes
            or outcome_ids != match_ids
            or heatmap_operation.attempted != len(matches)
            or heatmap_operation.succeeded
            + skipped_terminal_success
            + heatmap_operation.not_available
            + deferred
            != len(matches)
            or heatmap_operation.not_available != unavailable
            or deferred_meta != deferred
            or type(typed_asset_writes) is not int
            or typed_asset_writes + identity_repaired != heatmap_operation.succeeded
            or skipped_terminal_success < 0
        ):
            contract_operation.errors.append(
                "heatmap collector did not produce one terminal outcome per target"
            )
        else:
            contract_operation.succeeded = len(matches)
            contract_operation.counts["terminal_targets"] = len(matches)
        operations.append(contract_operation)
        rc, payload = finish()
        selection_payload = {
            "profile": HEATMAP_COLLECTOR_PROFILE,
            "entities": list(HEATMAP_COLLECTOR_ENTITIES),
            "explicit_scopes": [],
            "competition_limit": 0,
            "season_limit": 0,
            "planned_scopes": [],
            "completed_scopes": [],
            "completed_transfer_competition_ids": [],
            "requests_per_minute": args.requests_per_minute,
            "scope_plan_signature": heatmap_collector_plan_signature(matches),
            "heatmap_collector": {
                "profile": HEATMAP_COLLECTOR_PROFILE,
                "matches": matches,
                "match_count": len(matches),
                "matches_sha256": matches_sha256,
                "match_limit": args.match_limit,
            },
            "target_outcomes": target_outcomes,
        }
        if deferred > 0 and is_deferred:
            selection_payload["deferred_reason"] = deferred_reason
            selection_payload["deferred_count"] = deferred
            if rc == 0 and payload.get("stop_reason") != "ban":
                payload["status"] = "partial_success"
                payload["complete"] = False
        payload["selection"] = selection_payload
        return rc, payload

    if isinstance(source_refresh, Mapping):
        player_operation = service.sync_player_snapshots(
            source_refresh["player_ids"],
            # A task retry may follow partial durable commits. Force the same
            # immutable seven identities to be observed again so retries stay
            # idempotent instead of turning fresh successes into skips.
            force_refresh=True,
            capture_terminal_outcomes=True,
        )
        operations.append(player_operation)

        raw_outcomes = player_operation.metadata.get("terminal_outcomes")
        valid_outcome_shape = (
            isinstance(raw_outcomes, list)
            and len(raw_outcomes) == source_refresh["target_count"]
            and all(
                isinstance(item, Mapping)
                and set(item) == {"player_id", "status"}
                and type(item.get("player_id")) is int
                and isinstance(item.get("status"), str)
                for item in raw_outcomes
            )
        )
        outcome_by_player = (
            {int(item["player_id"]): str(item["status"]) for item in raw_outcomes}
            if valid_outcome_shape
            else {}
        )
        target_outcomes = [
            {
                **target,
                "status": outcome_by_player.get(target["player_id"], "missing"),
            }
            for target in source_refresh["targets"]
        ]
        profile_validation = OperationResult(
            "player_source_refresh_contract",
            attempted=source_refresh["target_count"],
            metadata={
                "profile": source_refresh["profile"],
                "targets_sha256": source_refresh["sha256"],
                "target_outcomes": target_outcomes,
            },
        )
        accepted = {"success", "not_available"}
        intentional_not_available = int(
            player_operation.metadata.get("intentional_not_available") or 0
        )
        reported_not_available = sum(
            item["status"] == "not_available" for item in target_outcomes
        )
        if (
            not valid_outcome_shape
            or player_operation.attempted != source_refresh["target_count"]
            or len(outcome_by_player) != source_refresh["target_count"]
            or set(outcome_by_player) != set(source_refresh["player_ids"])
            or any(item["status"] not in accepted for item in target_outcomes)
            or player_operation.skipped != 0
            or player_operation.not_available != reported_not_available
            or intentional_not_available != reported_not_available
        ):
            profile_validation.errors.append(
                "source refresh did not produce exactly seven terminal outcomes"
            )
        else:
            profile_validation.succeeded = source_refresh["target_count"]
            profile_validation.counts["terminal_targets"] = source_refresh[
                "target_count"
            ]
        operations.append(profile_validation)

        rc, payload = finish()
        payload["selection"] = {
            "profile": source_refresh["profile"],
            "entities": ["players"],
            "explicit_scopes": [],
            "competition_limit": 0,
            "season_limit": 0,
            "scope_plan_signature": source_refresh["plan_signature"],
            "planned_scopes": [],
            "completed_scopes": [],
            "completed_transfer_competition_ids": [],
            "requests_per_minute": args.requests_per_minute,
            "source_refresh": {
                key: source_refresh[key]
                for key in (
                    "profile",
                    "artifact",
                    "sha256",
                    "target_count",
                    "targets",
                    "plan_signature",
                )
            },
            "target_outcomes": target_outcomes,
        }
        return rc, payload

    if getattr(args, "match_ids", None):
        ids = sorted(set(args.match_ids))
        rows = service.repository.stored_match_rows(ids)
        found = {int(row["match_id"]) for row in rows}
        if found != set(ids):
            operations.append(OperationResult(
                "match_payloads", errors=[f"missing saved match metadata: {sorted(set(ids) - found)}"],
            ))
        else:
            for row in {int(row["match_id"]): row for row in rows}.values():
                bundle = SeasonBundle(
                    ScopeRef(int(row["competition_id"]), row["source_season_key"]),
                    details={}, capabilities={}, matches=(row,),
                )
                operation = service.sync_match_payloads(
                    bundle, include_unfinished=True, force_refresh=True,
                )
                if operation.succeeded != 1:
                    operation.retryable.append(
                        f"match {row['match_id']} refresh incomplete: "
                        f"{operation.metadata.get('deferred_reason', 'no successful payload')}"
                    )
                operations.append(operation)
        return finish()

    explicit_scopes = _parse_scopes(args.scope)
    explicit_ids = {competition_id for competition_id, _ in explicit_scopes}
    daily_competition_ids = {
        int(value) for value in getattr(args, "daily_competition_ids", ())
    }
    requested_competition_ids = explicit_ids | daily_competition_ids
    entities = _selected_native_entities(args)

    bounded_wave = (
        automatic_catalog
        and args.mode in {"refresh", "daily", "backfill"}
        and "matches" in entities
    )

    match_bundles = WaveMap(wave_store) if bounded_wave else {}

    def _recover_stored_match_bundles():
        # Nested helper so grouped/rows/row/bundle all expire before catalog
        # processing; group order and the single stored_match_rows call are
        # identical to the inline version.
        grouped = {}
        for row in service.repository.stored_match_rows():
            identity = (int(row["competition_id"]), str(row["source_season_key"]))
            if explicit_scopes and identity not in explicit_scopes:
                continue
            if daily_competition_ids and identity[0] not in daily_competition_ids:
                continue
            grouped.setdefault(identity, []).append(row)
        for identity, rows in grouped.items():
            bundle = SeasonBundle(
                ScopeRef(*identity), details={}, capabilities={}, matches=tuple(rows),
            )
            if bounded_wave:
                # Bound historical early match data: the same compact projection
                # the late pass needs, spilled once.
                match_bundles[identity] = compact_late_bundle(bundle)
            else:
                match_bundles[identity] = bundle
            # Finish raw-first publication before any discovery, deadline or
            # season-budget gate can hide it. This pass cannot schedule HTTP.
            if any(service._recover_match_fetch(match) is not None for match in rows):
                operations.append(service.sync_match_payloads(bundle, phase="recovery"))

    if "matches" in entities and args.mode not in {"replay", "discover"}:
        _recover_stored_match_bundles()

    if bounded_wave:
        catalog = service.discover_catalog(wave_store=wave_store)
    else:
        catalog = service.discover_catalog()
    operations.append(catalog.operation)
    if catalog.discovery is None:
        _, payload = finish()
        return 1, payload

    classifications = list(catalog.classifications)
    catalog_ids = {item.competition.competition_id for item in classifications}
    scope_validation = OperationResult("scope_validation")
    if automatic_catalog:
        catalog_ids_evidence = sorted(catalog_ids)
        evidence_by_id = dict(getattr(catalog, "evidence", {}) or {})
        missing_evidence = sorted(catalog_ids - set(evidence_by_id))
        if missing_evidence:
            scope_validation.errors.append(
                "automatic catalog IDs lack durable profile evidence: "
                + ",".join(map(str, missing_evidence))
            )
        catalog_decisions_evidence = [
            _catalog_decision_payload(evidence_by_id[competition_id])
            for competition_id in catalog_ids_evidence
            if competition_id in evidence_by_id
        ]
    unknown_ids = sorted(requested_competition_ids - catalog_ids)
    if unknown_ids:
        scope_validation.errors.append(
            "requested competition IDs are absent from allLeagues: "
            + ",".join(map(str, unknown_ids))
        )
    by_id = {item.competition.competition_id: item for item in classifications}
    for competition_id in sorted(requested_competition_ids & catalog_ids):
        classification = by_id[competition_id]
        if classification.decision.value != "included":
            scope_validation.errors.append(
                f"requested competition {competition_id} is "
                f"{classification.decision.value}: {classification.reason}"
            )
    if scope_validation.errors:
        operations.append(scope_validation)

    candidates = [
        item
        for item in classifications
        if (
            (not explicit_ids or item.competition.competition_id in explicit_ids)
            and (
                not daily_competition_ids
                or item.competition.competition_id in daily_competition_ids
            )
            and item.decision.value == "included"
        )
    ]
    if automatic_catalog:
        candidate_ids = [item.competition.competition_id for item in candidates]
        bulk_lookup = getattr(service.repository, "competition_discovery_times", None)
        if bulk_lookup is not None:
            discovery_times = bulk_lookup(candidate_ids)
        else:
            # Older injected repositories expose only the single-entity reader.
            discovery_times = {}
            latest_attempt = getattr(service.repository, "latest_entity_attempt", None)
            if latest_attempt is not None:
                for competition_id in candidate_ids:
                    previous = latest_attempt("competition_seasons", competition_id)
                    if previous:
                        timestamp = match_time(previous.get("completed_at"))
                        if timestamp is not None:
                            discovery_times[competition_id] = timestamp
        candidates.sort(
            key=lambda item: (
                discovery_times.get(item.competition.competition_id, datetime.min),
                item.competition.competition_id,
            )
        )
    else:
        candidates.sort(
            key=lambda item: (
                item.competition.competition_id not in MANDATORY_COMPETITION_IDS,
                item.competition.competition_id,
            )
        )
    all_candidates = list(candidates)
    discovery_plan = OperationResult("competition_discovery_plan")
    if args.competition_limit:
        deferred = candidates[args.competition_limit :]
        candidates = candidates[: args.competition_limit]
        discovery_plan.skipped = len(deferred)
        discovery_plan.metadata["deferred_competition_ids"] = [
            item.competition.competition_id for item in deferred
        ]
        add_automatic_deferral(
            kind="budget",
            target_type="competition_discovery",
            targets=discovery_plan.metadata["deferred_competition_ids"],
            reason="configured competition budget deferred discovery",
        )
    discovery_plan.counts["planned_competitions"] = len(candidates)
    operations.append(discovery_plan)

    seasons = []
    selected_fetches = WaveMap(wave_store) if bounded_wave else {}
    max_attempts = max(1, int(getattr(service.transport, "max_attempts", 1)))
    discovery_capacity = service.ledger.remaining_requests // max_attempts
    budget_deferred = candidates[discovery_capacity:]
    candidates = candidates[:discovery_capacity]
    if budget_deferred:
        discovery_plan.skipped += len(budget_deferred)
        discovery_plan.retryable.append(
            f"request budget deferred {len(budget_deferred)} competitions"
        )
        discovery_plan.metadata["budget_deferred_competition_ids"] = [
            item.competition.competition_id for item in budget_deferred
        ]
        add_automatic_deferral(
            kind="budget",
            target_type="competition_discovery",
            targets=discovery_plan.metadata["budget_deferred_competition_ids"],
            reason="request budget deferred competition discovery",
        )
    discovery_reuse_ttl = None
    if automatic_catalog and not explicit_scopes:
        if args.mode == "backfill":
            discovery_reuse_ttl = BACKFILL_DISCOVERY_REUSE_TTL
        elif args.mode == "refresh":
            discovery_reuse_ttl = REFRESH_DISCOVERY_REUSE_TTL
    discovery_kwargs = (
        {"fresh_reuse_ttl": discovery_reuse_ttl}
        if discovery_reuse_ttl is not None
        else {}
    )
    if bounded_wave:
        # WaveProfiles membership/keys are cheap: never materialize a dict.
        # Bounded discovery returns a ONE-SHOT iterable, consumed exactly once
        # below for both classification and action/season metadata.
        discovery_results = service.discover_competitions(
            candidates,
            profile_payloads=catalog.profile_payloads,
            wave_store=wave_store,
            **discovery_kwargs,
        )
        revalidated_by_id = {}
        selected_scope_identities = []
        for discovered in discovery_results:
            competition_id = discovered.competition.competition_id
            revalidated_by_id[competition_id] = discovered.classification
            operations.append(discovered.operation)
            seasons.extend(discovered.seasons)
            bundle = discovered.selected_bundle
            if bundle is None:
                continue
            identity = tuple(bundle.scope.identity[:2])
            # Keep only the selected calendar scope and COMPLETE matches rows.
            match_bundles[identity] = SeasonBundle(
                bundle.scope, details={}, capabilities={}, matches=bundle.matches,
            )
            selected_scope_identities.append(identity)
            if discovered.fetch is None or discovered.operation.metadata.get(
                "reused_fresh_discovery"
            ):
                continue
            if competition_id in catalog.profile_payloads:
                # Previously probed catalog root: reuse the stored fetch offset.
                selected_fetches.link(
                    identity,
                    catalog.profile_payloads.fetches.offset(str(competition_id)),
                )
            else:
                # Freshly re-fetched cached profile: insert normally.
                selected_fetches[identity] = discovered.fetch
    else:
        candidate_profile_payloads = {
            item.competition.competition_id: catalog.profile_payloads[
                item.competition.competition_id
            ]
            for item in candidates
            if item.competition.competition_id in catalog.profile_payloads
        }
        discovery_results = service.discover_competitions(
            candidates,
            profile_payloads=candidate_profile_payloads,
            **discovery_kwargs,
        )
        revalidated_by_id = {
            discovered.competition.competition_id: discovered.classification
            for discovered in discovery_results
        }
        for discovered in discovery_results:
            operations.append(discovered.operation)
            seasons.extend(discovered.seasons)
            if (
                discovered.selected_bundle is not None
                and discovered.fetch is not None
                and not discovered.operation.metadata.get("reused_fresh_discovery")
            ):
                selected_fetches[discovered.selected_bundle.scope.identity[:2]] = (
                    discovered.fetch
                )

    if revalidated_by_id:
        classifications = [
            revalidated_by_id.get(
                item.competition.competition_id, item
            )
            for item in classifications
        ]
        all_candidates = [
            revalidated_by_id.get(
                item.competition.competition_id, item
            )
            for item in all_candidates
            if revalidated_by_id.get(
                item.competition.competition_id, item
            ).decision.value
            == "included"
        ]
        for competition_id in sorted(requested_competition_ids & catalog_ids):
            revalidated = revalidated_by_id.get(competition_id)
            if revalidated is None or revalidated.decision.value == "included":
                continue
            scope_validation.errors.append(
                f"requested competition {competition_id} became "
                f"{revalidated.decision.value} after fresh profile validation: "
                f"{revalidated.reason}"
            )
        if scope_validation.errors and scope_validation not in operations:
            operations.append(scope_validation)

    if automatic_catalog:
        buffered_evidence = getattr(service, "_catalog_evidence", None)
        if isinstance(buffered_evidence, Mapping) and catalog_ids <= set(
            buffered_evidence
        ):
            evidence_by_id = {
                competition_id: buffered_evidence[competition_id]
                for competition_id in catalog_ids
            }
        else:
            evidence_by_id = dict(
                service.repository.latest_scope_evidence(catalog_ids)
            )
            if isinstance(buffered_evidence, Mapping):
                for competition_id in catalog_ids:
                    if competition_id in buffered_evidence:
                        evidence_by_id[competition_id] = buffered_evidence[
                            competition_id
                        ]
        missing_evidence = sorted(catalog_ids - set(evidence_by_id))
        if missing_evidence:
            scope_validation.errors.append(
                "automatic catalog IDs lack durable post-discovery profile evidence: "
                + ",".join(map(str, missing_evidence))
            )
            if scope_validation not in operations:
                operations.append(scope_validation)
        catalog_decisions_evidence = [
            _catalog_decision_payload(evidence_by_id[competition_id])
            for competition_id in catalog_ids_evidence
            if competition_id in evidence_by_id
        ]
    freshly_validated_included_ids = {
        int(competition_id) for competition_id in catalog.profile_payloads
    }
    freshly_validated_included_ids.update(
        competition_id
        for competition_id, classification in revalidated_by_id.items()
        if classification.decision.value == "included"
    )

    discovered_identities = {season.identity for season in seasons}
    missing_scopes = sorted(set(explicit_scopes) - discovered_identities)
    if missing_scopes:
        # FotMob simply does not advertise every requested ID=season pair (a
        # competition that did not run that season). That is a property of the
        # source, not a run failure: turning it into an error made a whole
        # backfill chunk red even when every other requested scope was
        # collected. Unadvertised pairs are therefore reported as skipped, and
        # only a request where NOTHING asked for exists stays an error.
        scope_validation.skipped += len(missing_scopes)
        scope_validation.metadata["unadvertised_scopes"] = [
            format_scope_token(comp, season) for comp, season in missing_scopes
        ]
        if not (set(explicit_scopes) & discovered_identities):
            scope_validation.errors.append(
                "requested exact scopes were not advertised by FotMob: "
                + ",".join(
                    format_scope_token(comp, season)
                    for comp, season in missing_scopes
                )
            )
        if scope_validation not in operations:
            operations.append(scope_validation)

    mode = RunMode("daily" if args.mode == "refresh" else args.mode)
    scope_entities = frozenset({"season", *(entities - {"transfers"})})
    contract_entities = frozenset({*scope_entities, *(entities & {"transfers"})})
    transfer_window = "1year" if mode == RunMode.DAILY else "all"
    scope_policy = {
        "match_policy": "finished_only",
        "leaderboard_policy": "all_advertised",
        "team_policy": "global_observed_snapshot",
        "player_policy": "global_observed_snapshot",
    }
    if "transfers" in entities:
        scope_policy["transfer_policy"] = {
            "window": transfer_window,
            "pagination": "unique_hits",
            "completion_scope": "included_ids",
            "completion_signature": "catalog_contract",
        }
    automatic_lane = (
        ScopeLane.HISTORY
        if mode == RunMode.BACKFILL
        else ScopeLane.CURRENT
    )
    # Очередь актуалки идёт по долгу, а не по давности: волна планирует 300-360
    # скоупов, а успевает 6-160, поэтому порядок решает, что вообще соберётся.
    # Считается только в автоматической полосе актуалки: у кампании истории
    # контракта нет (`lane=None`), у backfill/discover/replay и явных скоупов
    # долг не спрашивают — ни чтения индекса, ни подсчёта.
    scope_debt: dict[tuple[int, str], int] = {}
    if automatic_catalog and mode == RunMode.DAILY:
        if bounded_wave:
            # Lazy iterator over selected discovered identities only: raw
            # stored-only scopes never enter the debt queue.
            scope_debt = _bundle_debt_counts(
                (
                    match_bundles.get(identity)
                    for identity in selected_scope_identities
                ),
                service.repository,
                datetime.now(timezone.utc).replace(tzinfo=None),
            )
        else:
            scope_debt = _scope_debt_counts(
                discovery_results,
                service.repository,
                datetime.now(timezone.utc).replace(tzinfo=None),
            )

    contract_scopes: tuple[tuple[int, str], ...] = ()
    if automatic_catalog:
        contract_scopes = (
            ()
            if mode == RunMode.DISCOVER
            else catalog_scope_obligation(
                classifications,
                seasons,
                mode=mode,
                lane=automatic_lane,
            )
        )
        if (
            catalog.fetch is None
            or not catalog.fetch.content_hash
            or not catalog.fetch.target_key
        ):
            scope_validation.errors.append(
                "automatic catalog contract lacks immutable allLeagues identity"
            )
        else:
            automatic_contract = build_catalog_contract(
                catalog_batch_id=deterministic_target_batch_id(
                    catalog.fetch.target_key,
                    catalog.fetch.content_hash,
                    PARSER_VERSION,
                    getattr(service, "run_id", run_id),
                ),
                catalog_content_hash=catalog.fetch.content_hash,
                classifier_version=CLASSIFIER_VERSION,
                parser_version=PARSER_VERSION,
                entities=contract_entities,
                entity_policy=scope_policy,
                included_ids=[
                    item.competition.competition_id
                    for item in classifications
                    if item.decision.value == "included"
                ],
                scopes=contract_scopes,
            )
        if scope_validation.errors and scope_validation not in operations:
            operations.append(scope_validation)
    # Две подписи с разными задачами.
    #
    # Контрактная (контентная) хеширует состав каталога и потому меняется, как
    # только источник открыл новый сезон или турнир. Как доказательство «этот
    # ран отвечал ровно за этот каталог» она верна и остаётся в отчёте.
    #
    # Журнальная зависит только от набора сущностей и политики полосы, то есть
    # стабильна между ранами. Ключом журнала обязана быть именно она: под
    # контентной подписью история попыток обнулялась каждый ран, планировщик
    # видел пустую карту, все скоупы получали last_attempt=datetime.min и обход
    # вечно начинался с головы очереди — хвост каталога не собирался никогда,
    # а раны при этом были зелёными.
    #
    # Полоса входит в журнальную подпись явно. Сегодня `current` и `history`
    # расходятся по ней случайно — через окно трансферов (`1year` против
    # `all`); стоит убрать `transfers` из состава полосы, и журналы молча
    # сольются, а `plan_seasons` перестанет планировать историей сезоны,
    # закрытые текущей полосой. Для неавтоматического режима формула не
    # меняется: её сверяют приёмка replay и regex публикации.
    journal_plan_signature = deterministic_plan_signature(
        contract_entities,
        policy=(
            {**scope_policy, "scope_lane": automatic_lane.value}
            if automatic_catalog
            else scope_policy
        ),
    )
    scope_plan_signature = (
        automatic_contract.plan_signature
        if automatic_contract is not None
        else journal_plan_signature
    )
    explicit_history = bool(explicit_scopes) and mode == RunMode.BACKFILL and not automatic_catalog

    if args.mode == RunMode.DISCOVER.value:
        rc, payload = finish()
        if automatic_contract is not None:
            payload["selection"] = {
                "entities": list(automatic_contract.entities),
                "explicit_scopes": [],
                "competition_limit": 0,
                "season_limit": args.season_limit,
                "scope_plan_signature": scope_plan_signature,
                "planned_scopes": [],
                "completed_scopes": [],
                "completed_transfer_competition_ids": [],
                "requests_per_minute": args.requests_per_minute,
                "scope_lane": automatic_lane.value,
                "catalog_contract": automatic_contract.as_dict(),
                "catalog_ids": catalog_ids_evidence,
                "catalog_decisions": catalog_decisions_evidence,
                "scope_attempts": [],
                "transfer_plan_signature": (
                    scope_plan_signature if "transfers" in entities else None
                ),
                "deferrals": automatic_deferrals,
            }
        return rc, payload
    previously_complete: set[tuple[int, str]] = set()
    if mode == RunMode.BACKFILL:
        # No run_id filter on purpose: service.run_id is the publication
        # generation_id, unique per DagRun, so scoping the resume set to it made
        # every @continuous drain iteration replan the very first chunk forever.
        # The drain resumes across DagRuns on plan_signature + parser_version;
        # a parser bump still reprocesses everything.
        previously_complete = service.repository.completed_scope_keys(
            journal_plan_signature,
        )
    elif mode == RunMode.REPLAY:
        for season in seasons:
            target = canonicalize_target(
                "leagues",
                {
                    "id": season.competition_id,
                    "season": season.source_season_key,
                },
            )
            if raw_store is not None and raw_store.has_target(target):
                previously_complete.add(season.identity)

    # A source gap resolves the campaign unit, but must never enter the
    # successful full-coverage journal (or its automatic-history bridge).
    explicit_gap_records = (
        service.repository.source_gap_scope_records(journal_plan_signature)
        if explicit_history else {}
    )
    gap_observed_at = datetime.now(timezone.utc).replace(tzinfo=None)
    resumed_gaps = {
        identity: record for identity, record in explicit_gap_records.items()
        if identity in explicit_scopes and identity not in previously_complete
        and timedelta(0) <= gap_observed_at - _naive_utc(record["completed_at"]) < SOURCE_GAP_REVIEW_AFTER
    }

    # The external campaign has one exact, un-laned season+matches contract.
    # Its marker is partial evidence for the wider automatic HISTORY plan, not
    # a full history completion: scopes still run for every other family and
    # the history journal keeps its own signature.  Dropping transfer_policy
    # reconstructs the unchanged explicit campaign policy exactly.
    campaign_plan_signature: str | None = None
    campaign_completed_scopes: set[tuple[int, str]] = set()
    if (
        automatic_catalog
        and mode == RunMode.BACKFILL
        and _CAMPAIGN_SCOPE_ENTITIES <= scope_entities
    ):
        campaign_plan_signature = deterministic_plan_signature(
            _CAMPAIGN_SCOPE_ENTITIES,
            policy={
                key: value
                for key, value in scope_policy.items()
                if key != "transfer_policy"
            },
        )
        campaign_completed_scopes = service.repository.completed_scope_keys(
            campaign_plan_signature
        )
    remaining_scope_entities = scope_entities - _CAMPAIGN_SCOPE_ENTITIES
    planner_complete_scopes = set(previously_complete)
    planner_complete_scopes.update(resumed_gaps)
    if campaign_plan_signature is not None and not remaining_scope_entities:
        # A season+matches-only history contract has nothing left to execute.
        # Keep the journals separate and let the exact campaign marker satisfy
        # this plan in memory; neither signature nor marker is rewritten.
        planner_complete_scopes.update(campaign_completed_scopes)

    attempt_states = (
        service.repository.scope_attempt_states(journal_plan_signature)
        if automatic_catalog and automatic_contract is not None
        else {}
    )
    history_completion_times = (
        service.repository.scope_completion_times(journal_plan_signature)
        if automatic_catalog and mode == RunMode.BACKFILL
        else {}
    )
    planning_observed_at = datetime.now(timezone.utc).replace(tzinfo=None)
    refresh_scopes = set()
    if "matches" in entities and mode not in {RunMode.REPLAY, RunMode.DISCOVER}:
        if not bounded_wave:
            # Bounded mode already stored the selected bundles while consuming
            # the one-shot discovery iterable; do not re-iterate it here.
            for discovered in discovery_results:
                if discovered.selected_bundle is not None:
                    bundle = discovered.selected_bundle
                    match_bundles[tuple(bundle.scope.identity[:2])] = bundle
        for identity, bundle in match_bundles.items():
            states = [service.match_refresh_state(match, planning_observed_at) for match in bundle.matches]
            if any(state.kind == "late" for state in states):
                refresh_scopes.add(identity)
        # Keep the campaign's family bridge only for scopes with no due card.
        campaign_completed_scopes -= refresh_scopes
        planner_complete_scopes -= refresh_scopes

    work = plan_seasons(
        classifications,
        seasons,
        mode=mode,
        previously_successful=planner_complete_scopes,
        explicit_scopes=(explicit_scopes or None),
        lane=(automatic_lane if automatic_catalog else None),
        attempt_states=attempt_states,
        scope_debt=scope_debt,
        match_refresh_scopes=refresh_scopes,
    )
    daily_scope_times = {}
    if mode == RunMode.DAILY and not automatic_catalog:
        daily_scope_times = service.repository.scope_completion_times(
            journal_plan_signature
        )
        work.sort(
            key=lambda work_item: (
                daily_scope_times.get(work_item.identity, datetime.min),
                work_item.priority,
                work_item.competition_id,
            )
        )
    def match_scope_priority(item):
        bundle = match_bundles.get(item.identity)
        states = (
            [service.match_refresh_state(match, planning_observed_at).kind for match in bundle.matches]
            if bundle is not None else []
        )
        return 0 if "primary" in states or bundle is None else (2 if "late" in states else 1)

    if "matches" in entities and mode != RunMode.REPLAY:
        work.sort(key=match_scope_priority)
    # Очередь кандидатов полосы: неизменное обязательство каталога минус
    # закрытые скоупы и признанные дыры источника, чей 30-дневный срок
    # пересмотра ещё не наступил. Планировщик временно исключает ровно те же
    # дыры; считать их долгом E4 означало красить штатно пустую волну.
    obligation_scopes = set(contract_scopes)
    cooling_source_gap_scopes = {
        identity
        for identity, state in attempt_states.items()
        if automatic_lane == ScopeLane.HISTORY
        and identity in obligation_scopes
        and state.outcome == "source_gap"
        and len(set(state.attempt_identities)) >= 2
        and planning_observed_at - _naive_utc(state.last_attempt_at)
        < SOURCE_GAP_REVIEW_AFTER
    }
    pending_candidate_scopes = (
        obligation_scopes - planner_complete_scopes - cooling_source_gap_scopes
    )
    work_plan = OperationResult(
        "season_work_plan",
        attempted=len(work),
        metadata={
            "scope_plan_signature": scope_plan_signature,
            # Ключ, по которому лежит история попыток в манифесте: без него
            # оператор не может ни проверить прогресс обхода запросом, ни
            # отличить «журнал переехал» от «журнал пуст».
            "journal_plan_signature": journal_plan_signature,
            "scope_entities": sorted(scope_entities),
            "already_complete_scopes": len(planner_complete_scopes),
            "history_complete_scopes": len(previously_complete),
            "obligation_scopes": len(obligation_scopes),
            "pending_candidate_scopes": len(pending_candidate_scopes),
            "cooling_source_gap_scopes": [
                format_scope_token(*identity)
                for identity in sorted(cooling_source_gap_scopes)
            ],
            "attempt_states": len(attempt_states),
            "daily_completion_timestamps": len(daily_scope_times),
            "debt_scopes": sum(1 for item in work if item.priority[1] == 0),
        },
    )
    if campaign_plan_signature is not None:
        campaign_eligible_scopes = obligation_scopes & campaign_completed_scopes
        work_plan.metadata["campaign_completion_bridge"] = {
            "plan_signature": campaign_plan_signature,
            "scope_entities": sorted(_CAMPAIGN_SCOPE_ENTITIES),
            "eligible_scopes": len(campaign_eligible_scopes),
            "planned_for_remaining_families": 0,
            "credited_family_scopes": {
                "matches": len(campaign_eligible_scopes),
                "season": len(campaign_eligible_scopes),
            },
            "replanned_family_scopes": {"matches": 0, "season": 0},
            "replanned_family_scope_tokens": {"matches": [], "season": []},
            "season_dependency_scopes": 0,
        }
    if automatic_catalog and mode == RunMode.DAILY:
        # Единственная наблюдаемая точка сигнала: N=0 при ненулевом долге в
        # утренней сводке означает, что признак сломан, и правку надо откатить.
        logger.info(
            "FotMob debt queue: debt_scopes=%s first=%s",
            work_plan.metadata["debt_scopes"],
            [
                format_scope_token(item.competition_id, item.source_season_key)
                for item in work[:5]
            ],
        )
    if (
        not work
        and mode in {RunMode.DAILY, RunMode.REPLAY}
        and not automatic_catalog
    ):
        work_plan.errors.append(
            f"{mode.value} discovered no eligible exact season targets"
        )
    if mode == RunMode.DAILY and daily_competition_ids:
        planned_competition_ids = {item.competition_id for item in work}
        missing_current_ids = sorted(daily_competition_ids - planned_competition_ids)
        if missing_current_ids:
            work_plan.errors.append(
                "daily cohort has no selected/latest season for competition IDs: "
                + ",".join(map(str, missing_current_ids))
            )
    planned_scopes = [
        format_scope_token(item.competition_id, item.source_season_key)
        for item in work
    ]
    attempt_operation = OperationResult("scope_attempts")

    def record_automatic_attempt(
        item,
        *,
        outcome: str,
        reason: str,
        next_retry_at: datetime | None = None,
        attempt_identities: tuple[str, ...] = (),
    ) -> None:
        if not automatic_catalog or automatic_contract is None:
            return
        previous = attempt_states.get(item.identity)
        if outcome == "deferred" and mode == RunMode.BACKFILL and previous and previous.awaiting_source_calendar:
            # The work plan records the budget/deadline deferral. No source
            # call superseded the calendar evidence that the next retry needs.
            reason = previous.reason
            attempt_identities = previous.attempt_identities
        attempt_operation.attempted += 1
        try:
            state = service.record_scope_attempt(
                item.competition_id,
                item.source_season_key,
                plan_signature=journal_plan_signature,
                outcome=outcome,
                reason=reason,
                next_retry_at=next_retry_at,
                attempt_identities=attempt_identities,
            )
            attempt_operation.succeeded += 1
            attempt_operation.metadata.setdefault("outcomes", []).append(
                _scope_attempt_payload(state, plan_signature=scope_plan_signature)
            )
        except Exception as exc:
            attempt_operation.errors.append(
                f"scope attempt {item.identity}: {type(exc).__name__}: {exc}"
            )

    if args.season_limit:
        deferred = work[args.season_limit :]
        work = work[: args.season_limit]
        work_plan.skipped += len(deferred)
        work_plan.metadata["limit_deferred_scopes"] = [
            format_scope_token(item.competition_id, item.source_season_key)
            for item in deferred
        ]
        deferred_at = datetime.now(timezone.utc).replace(tzinfo=None)
        deferred_tokens = [
            format_scope_token(item.competition_id, item.source_season_key)
            for item in deferred
        ]
        add_automatic_deferral(
            kind="budget",
            target_type="scope",
            targets=deferred_tokens,
            reason="configured season budget deferred scope",
        )
        for deferred_item in deferred:
            record_automatic_attempt(
                deferred_item,
                outcome="deferred",
                reason="configured season budget deferred scope",
                next_retry_at=deferred_at + timedelta(minutes=1),
            )
    if campaign_plan_signature is not None:
        bridged_work_scopes = {
            item.identity for item in work
        } & campaign_completed_scopes
        bridge = work_plan.metadata["campaign_completion_bridge"]
        bridge["planned_for_remaining_families"] = len(bridged_work_scopes)
        # A read-only parse can still materialize the bundle needed by
        # leaderboards, teams and players; it never commits season datasets.
        bridge["season_dependency_scopes"] = len(bridged_work_scopes)
    work_plan.counts["planned_scopes"] = len(work)
    operations.append(work_plan)
    if automatic_catalog:
        operations.append(attempt_operation)
    source_gap_scopes = [format_scope_token(*identity) for identity in sorted(resumed_gaps)]
    completed_scopes: list[str] = list(source_gap_scopes)
    for identity, record in sorted(resumed_gaps.items()):
        operations.append(OperationResult(
            "scope_source_gap", skipped=1,
            metadata={
                **record, "scope": format_scope_token(*identity),
                "completed_at": record["completed_at"].isoformat(), "resumed": True,
            },
        ))
    # Скоупы, у которых доказательства дыры источника уже собраны, но второго
    # наблюдения ещё нет. До #1255 такой скоуп шёл в work_plan.retryable и красил
    # первую попытку, хотя источник честно ответил «матчей нет».
    source_gap_candidates: list[str] = []
    # Отложенные источником сезоны (#2697), чья плановая перепроверка снова
    # получила отказ: исход ожидаемый, поэтому для цвета волны это не отказ.
    source_parked_scopes: list[str] = []
    # Сезоны без календаря (#2700), перепроверенные по сроку и снова отдавшие
    # только метаданные: исход ожидаемый, поэтому для цвета волны это не отказ.
    calendar_recheck_scopes: list[str] = []
    calendar_unavailable_scopes: list[str] = []
    replay_gap_entries: list[dict[str, Any]] = []

    def is_calendar_recheck(previous_attempt, calendar_unavailable: bool) -> bool:
        """Источник снова не дал календарь там, где уже не давал (#2700)."""

        return (
            automatic_catalog
            and calendar_unavailable
            and previous_attempt is not None
            and previous_attempt.awaiting_source_calendar
        )

    late_bundles = []
    memory_reported_at = [None]

    def report_wave_memory(*, force=False):
        # Every five minutes of wave time, and once before the final flush.
        now = time.monotonic()
        previous = memory_reported_at[0]
        if (
            force
            or previous is None
            or now - previous >= WAVE_MEMORY_REPORT_SECONDS
        ):
            memory_reported_at[0] = now
            _log_wave_memory(service.repository, service, late_bundles, started_at)

    def finalize_scope(
        item, bundle, scope_operations, player_ids, calendar_unavailable, observed_at,
    ) -> tuple[bool, bool]:
        scope_key = format_scope_token(item.competition_id, item.source_season_key)
        budget_failure = False
        outstanding = {
            item.entity: _outstanding_targets(item)
            for item in scope_operations
            if _outstanding_targets(item)
        }
        source_missing_matches = sum(
            int(operation.metadata.get("intentional_not_available") or 0)
            for operation in scope_operations
            if operation.entity == "match_payloads"
        )
        scope_ok = (
            bool(bundle is not None)
            and all(item.ok for item in scope_operations)
            and not outstanding
            and source_missing_matches == 0
        )
        deferral = next((
            operation.metadata["deferred_reason"]
            for operation in scope_operations
            if operation.entity == "match_payloads"
            and operation.metadata.get("deferred_reason")
        ), None)
        if deferral and all(operation.ok for operation in scope_operations) and outstanding:
            reason = (
                "run deadline deferred late matches" if deferral == "deadline"
                else f"match budget deferred scope: {deferral}"
            )
            add_automatic_deferral(
                kind="deadline" if deferral == "deadline" else "budget",
                target_type="scope", targets=[scope_key], reason=reason,
            )
            record_automatic_attempt(
                item, outcome="deferred", reason=reason,
                next_retry_at=observed_at + timedelta(minutes=1),
            )
            if not automatic_catalog:
                work_plan.retryable.append(f"scope {scope_key} incomplete; {reason}")
            work_plan.metadata.setdefault("incomplete_scopes", []).append(
                {"scope": scope_key, "outstanding": outstanding}
            )
            return False, True
        if (
            explicit_history and bundle is not None and source_missing_matches > 0
            and all(operation.ok and not operation.review_required for operation in scope_operations)
            and not outstanding
        ):
            proofs = {
                str(proof["match_id"]): proof
                for operation in scope_operations if operation.entity == "match_payloads"
                for proof in operation.metadata.get("source_gap_matches", [])
            }
            known_times = all(
                _match_kickoff(match.get("utc_time")) is not None
                for match in bundle.matches if str(match.get("match_id")) in proofs
            )
            if proofs and known_times and not _unconfirmed_gap_matches(
                bundle.matches, service.repository, observed_at, run_id,
            ):
                gap = OperationResult("scope_source_gap", attempted=1, metadata={"scope": scope_key})
                try:
                    paths, evidence = service.record_scope_source_gap(
                        bundle, plan_signature=journal_plan_signature,
                        scope_entities=scope_entities, source_gap_matches=list(proofs.values()),
                    )
                    gap.tables.extend(paths)
                    gap.metadata.update(evidence)
                    gap.succeeded = 1
                    work_plan.succeeded += 1
                    source_gap_scopes.append(scope_key)
                    completed_scopes.append(scope_key)
                except Exception as exc:
                    gap.record_exception(f"scope {scope_key} source gap: {type(exc).__name__}: {exc}", exc)
                operations.append(gap)
                return gap.ok, False
        if scope_ok and bundle is not None:
            descriptors = (
                (
                    *bundle.player_categories,
                    *bundle.team_categories,
                )
                if "leaderboards" in entities
                else ()
            )
            expected_matches = (
                [
                    match.get("match_id")
                    for match in bundle.matches
                    if match.get("finished")
                ]
                if "matches" in entities
                else []
            )
            expected_teams = (
                [team.get("team_id") for team in bundle.teams]
                if "teams" in entities
                else []
            )
            coverage = {
                "scope_entities": sorted(scope_entities),
                "leaderboard_identity_hash": _identity_hash(
                    (
                        descriptor.participant_type,
                        descriptor.name,
                        descriptor.fetch_all_url,
                        descriptor.source_order,
                    )
                    for descriptor in descriptors
                ),
                "match_identity_hash": _identity_hash(expected_matches),
                "team_identity_hash": _identity_hash(expected_teams),
                "player_identity_hash": _identity_hash(
                    player_ids if "players" in entities else ()
                ),
            }
            counts = {
                "leaderboards": len(descriptors),
                "matches": len(expected_matches),
                "teams": len(expected_teams),
                "players": len(player_ids) if "players" in entities else 0,
            }
            completion = OperationResult(
                "scope_completion",
                attempted=1,
                metadata={"scope": scope_key, **coverage},
            )
            try:
                completion.tables.extend(
                    service.record_scope_completion(
                        item.competition_id,
                        item.source_season_key,
                        plan_signature=journal_plan_signature,
                        coverage=coverage,
                        counts=counts,
                    )
                )
                completion.succeeded = 1
                completion.counts["scopes"] = 1
                work_plan.succeeded += 1
                completed_scopes.append(scope_key)
                record_automatic_attempt(
                    item,
                    outcome="success",
                    reason="scope completion committed",
                    next_retry_at=(
                        observed_at
                        + min(
                            _schedule_cooldown(bundle.matches, observed_at),
                            _match_refresh_cooldown(bundle.matches, service, observed_at),
                        )
                        if automatic_lane == ScopeLane.CURRENT
                        else None
                    ),
                    attempt_identities=(f"{run_id}:{scope_key}",),
                )
            except Exception as exc:
                completion.record_exception(
                    f"scope {scope_key}: {type(exc).__name__}: {exc}", exc
                )
                infrastructure_failure = bool(
                    completion.metadata.get("infrastructure_failures")
                )
                record_automatic_attempt(
                    item,
                    outcome="retryable" if infrastructure_failure else "terminal",
                    reason=f"scope completion commit failed: {type(exc).__name__}",
                    next_retry_at=(
                        _scope_retry_due(1, observed_at)
                        if infrastructure_failure else None
                    ),
                    attempt_identities=(f"{run_id}:{scope_key}",),
                )
            operations.append(completion)
        else:
            previous_attempt = attempt_states.get(item.identity)
            attempt_identity = f"{run_id}:{scope_key}"
            prior_identities = (
                previous_attempt.attempt_identities
                if previous_attempt is not None
                else ()
            )
            # Доказательства дыры источника (первое наблюдение) и её признание
            # (второе наблюдение) разделены: промоушен в source_gap по-прежнему
            # требует двух независимых наблюдений, а вот КРАСИТЬ волну первое
            # наблюдение больше не обязано.
            source_gap_evidence = (
                automatic_catalog
                and source_missing_matches > 0
                and bool(bundle is not None)
                and all(operation.ok for operation in scope_operations)
                and not outstanding
            )
            source_gap = (
                source_gap_evidence
                and previous_attempt is not None
                and previous_attempt.outcome in {"retryable", "source_gap"}
                and previous_attempt.reason
                in {_SOURCE_GAP_RETRY_REASON, _SOURCE_GAP_REASON}
                and len(set((*prior_identities, attempt_identity))) >= 2
            )
            budget_failure = any(
                _is_budget_deferral_error(error)
                for operation in scope_operations
                for error in operation.errors
            )
            hard_failure = any(operation.terminal for operation in scope_operations) or any(
                not _is_budget_deferral_error(error)
                for operation in scope_operations
                for error in operation.errors
            )
            work_plan_retryable = (
                f"scope {scope_key} incomplete; outstanding={outstanding}"
            )
            # Неподтверждённая дыра источника (#1450) возвращает скоуп через 2 ч:
            # матч с «данных нет» переспрашивается, пока не подтверждён.
            gap_retry_due = (
                observed_at + CURRENT_SCOPE_OBLIGATION_COOLDOWN
                if source_missing_matches > 0
                and bundle is not None
                and _unconfirmed_gap_matches(
                    bundle.matches, service.repository, observed_at, run_id
                )
                else None
            )
            if source_gap:
                gap_identities = tuple(
                    dict.fromkeys((*prior_identities, attempt_identity))
                )[-2:]
                record_automatic_attempt(
                    item,
                    outcome="source_gap",
                    reason=_SOURCE_GAP_REASON,
                    next_retry_at=(
                        min(
                            observed_at + timedelta(hours=48),
                            # #1546: дыра по старому матчу не должна отменять
                            # возврат после ближайшего матча по расписанию (#1193).
                            # bundle здесь не None — это условие source_gap_evidence.
                            observed_at
                            + _schedule_cooldown(bundle.matches, observed_at),
                            gap_retry_due or datetime.max,
                        )
                        if automatic_lane == ScopeLane.CURRENT
                        else None
                    ),
                    attempt_identities=gap_identities,
                )
                work_plan.succeeded += 1
            else:
                source_gap_candidate = source_gap_evidence and not hard_failure
                # Неудачная перепроверка архивного сезона без календаря держит
                # прежнее расписание (`calendar_revalidation`), а не лестницу 5xx.
                server_error_status = (
                    None
                    if calendar_unavailable
                    else _season_server_error_status(scope_operations)
                )
                server_error_failures = (
                    None
                    if server_error_status is None
                    else _consecutive_source_server_errors(previous_attempt, scope_key)
                )
                scope_parked = (
                    automatic_catalog
                    and server_error_failures is not None
                    and server_error_failures >= _SOURCE_SERVER_ERROR_PARK_AFTER
                )
                if scope_parked:
                    source_parked_scopes.append(scope_key)
                calendar_recheck = is_calendar_recheck(previous_attempt, calendar_unavailable)
                if calendar_recheck:
                    calendar_recheck_scopes.append(scope_key)
                if source_gap_candidate:
                    # Признак класса сохраняется в отчёте (метаданные плана и
                    # selection), но не как строка ошибки: иначе кандидат
                    # красит волну ещё до того, как дыра признана.
                    source_gap_candidates.append(scope_key)
                    work_plan.metadata.setdefault(
                        "source_gap_candidate_scopes", []
                    ).append(scope_key)
                elif scope_parked:
                    # То же для отложенного источником сезона (#2697): отказ
                    # ожидаем, в журнале попытка остаётся retryable.
                    pass
                elif calendar_recheck:
                    # И для повторной перепроверки сезона без календаря (#2700).
                    pass
                elif not hard_failure or not automatic_catalog:
                    work_plan.retryable.append(work_plan_retryable)
                next_due = (
                    _source_server_error_retry_due(
                        server_error_failures,
                        previous_attempt.attempt_count if previous_attempt else 0,
                        observed_at,
                    )
                    if server_error_failures is not None
                    else _scope_retry_due(
                        (previous_attempt.attempt_count + 1 if previous_attempt else 1),
                        observed_at,
                    )
                )
                # attempt_count includes successful historical runs. A transient
                # outage must not inherit their 24-hour backoff tier (C1 5991933).
                if any(op.metadata.get("infrastructure_failures") for op in scope_operations):
                    next_due = min(next_due, _scope_retry_due(1, observed_at))
                if gap_retry_due is not None:
                    next_due = min(next_due, gap_retry_due)
                if hard_failure:
                    failure_reason = "schema or entity processing failure"
                elif source_missing_matches and not outstanding:
                    failure_reason = _SOURCE_GAP_RETRY_REASON
                elif calendar_unavailable:
                    failure_reason = "source_calendar_unavailable"
                elif server_error_status is not None:
                    failure_reason = _source_server_error_reason(
                        scope_key, server_error_status, server_error_failures
                    )
                else:
                    failure_reason = work_plan_retryable
                record_automatic_attempt(
                    item,
                    outcome="terminal" if hard_failure else "retryable",
                    reason=failure_reason,
                    next_retry_at=None if hard_failure else next_due,
                    attempt_identities=tuple(
                        dict.fromkeys((*prior_identities, attempt_identity))
                    ),
                )
            work_plan.metadata.setdefault("incomplete_scopes", []).append(
                {"scope": scope_key, "outstanding": outstanding}
            )
            player_operations = [
                operation
                for operation in scope_operations
                if operation.entity == "player_snapshots"
            ]
            missing_player_ids = (
                _player_replay_missing_raw_ids(player_operations[0])
                if mode == RunMode.REPLAY and len(player_operations) == 1
                else None
            )
            other_operations = [
                operation
                for operation in scope_operations
                if not player_operations or operation is not player_operations[0]
            ]
            if (
                missing_player_ids is not None
                and all(operation.ok for operation in other_operations)
                and outstanding == {"player_snapshots": len(missing_player_ids)}
            ):
                replay_gap_entries.append(
                    {
                        "scope": scope_key,
                        "outstanding": outstanding,
                        "work_plan_retryable": work_plan_retryable,
                        "player_operation": player_operations[0],
                        "missing_player_ids": list(missing_player_ids),
                    }
                )

        return scope_ok, budget_failure

    # Keep primary entities of each scope together so season discovery cannot
    # consume the whole request budget before child entities. Scope completion
    # waits until the late pass after primary collection across the wave.
    inventory_preload = getattr(service.repository, "scope_inventory", None)
    inventory_target_types = tuple(
        target_type
        for entity, target_type in (
            ("season", "league_season"),
            ("leaderboards", "leaderboard"),
            ("matches", "match"),
        )
        if entity in entities
    )
    chunk_size = max(1, int(DISCOVERY_INVENTORY_SCOPES))
    stop_work = False
    work_index = 0
    for chunk_start in range(0, len(work), chunk_size):
        if stop_work:
            break
        chunk = work[chunk_start : chunk_start + chunk_size]
        deadline_at = getattr(args, "deadline_at", None)
        pre_observed = datetime.now(timezone.utc).replace(tzinfo=None)
        chunk_deferred = (
            (deadline_at is not None and pre_observed >= deadline_at)
            or (automatic_catalog and service.ledger.remaining_requests < max_attempts)
        )
        inventory_ctx = (
            inventory_preload(
                [(chunk_item.competition_id, chunk_item.source_season_key) for chunk_item in chunk],
                inventory_target_types,
            )
            if (
                inventory_preload is not None
                and len(chunk) >= 2
                and inventory_target_types
                and not chunk_deferred
            )
            else nullcontext()
        )
        with inventory_ctx:
            for item in chunk:
                scope_key = format_scope_token(item.competition_id, item.source_season_key)
                campaign_scope_complete = item.identity in campaign_completed_scopes
                observed_at = datetime.now(timezone.utc).replace(tzinfo=None)
                report_wave_memory()
                deadline_at = getattr(args, "deadline_at", None)
                deferred_reason = None
                if deadline_at is not None and observed_at >= deadline_at:
                    deferred_reason = "run deadline deferred scope"
                elif automatic_catalog and service.ledger.remaining_requests < max_attempts:
                    deferred_reason = "request budget deferred scope"
                if deferred_reason is not None:
                    deferred = work[work_index:]
                    work_plan.skipped += len(deferred)
                    work_plan.metadata.setdefault("runtime_deferred_scopes", []).extend(
                        format_scope_token(value.competition_id, value.source_season_key)
                        for value in deferred
                    )
                    add_automatic_deferral(
                        kind=("deadline" if "deadline" in deferred_reason else "budget"),
                        target_type="scope",
                        targets=[
                            format_scope_token(value.competition_id, value.source_season_key)
                            for value in deferred
                        ],
                        reason=deferred_reason,
                    )
                    for deferred_item in deferred:
                        record_automatic_attempt(
                            deferred_item,
                            outcome="deferred",
                            reason=deferred_reason,
                            next_retry_at=observed_at + timedelta(minutes=1),
                        )
                    stop_work = True
                    break
                scope_operations = []
                player_ids: set[int] = set()
                season_method = (
                    service.read_season_dependency
                    if campaign_scope_complete
                    else service.sync_season
                )
                previous_attempt = attempt_states.get(item.identity)
                revalidate_unavailable = (
                    automatic_catalog and mode == RunMode.BACKFILL
                    and previous_attempt is not None and previous_attempt.awaiting_source_calendar
                )
                operation, bundle = season_method(
                    item.competition_id,
                    item.source_season_key,
                    prefetched=selected_fetches.get(item.identity),
                    **({"revalidate_unavailable": True} if revalidate_unavailable else {}),
                )
                if campaign_scope_complete and operation.metadata.get("calendar_recovered_from"):
                    # The old campaign marker predates this recovered calendar. Its
                    # match family must complete under the normal history rules.
                    campaign_scope_complete = False
                    bridge = work_plan.metadata["campaign_completion_bridge"]
                    bridge["replanned_family_scopes"]["matches"] += 1
                    bridge["replanned_family_scope_tokens"]["matches"].append(scope_key)
                    bridge["credited_family_scopes"]["matches"] -= 1
                    if operation.metadata.get("persisted"):
                        bridge["replanned_family_scopes"]["season"] += 1
                        bridge["replanned_family_scope_tokens"]["season"].append(scope_key)
                        bridge["credited_family_scopes"]["season"] -= 1
                        bridge["season_dependency_scopes"] -= 1
                operations.append(operation)
                scope_operations.append(operation)
                calendar_unavailable = (
                    bundle is None
                    and operation.metadata.get("calendar_unavailability", {}).get("reason")
                    == "source_calendar_unavailable"
                )
                if calendar_unavailable:
                    calendar_unavailable_scopes.append(scope_key)
                if bundle is None:
                    # Отказ на перепроверке отложенного источником сезона
                    # (#2697) и повторный «календаря нет» (#2700) остаются в
                    # метаданных плана и selection, но не строкой ошибки: иначе
                    # они красят волну.
                    if not (
                        automatic_catalog
                        and (
                            _is_parked_source_error(
                                previous_attempt, scope_key, scope_operations
                            )
                            or is_calendar_recheck(previous_attempt, calendar_unavailable)
                        )
                    ):
                        work_plan.retryable.append(f"scope {scope_key} has no season bundle")
                else:
                    if "leaderboards" in entities:
                        leaderboard_operation = service.sync_leaderboards(bundle)
                        operations.append(leaderboard_operation)
                        scope_operations.append(leaderboard_operation)

                    if "matches" in entities and not campaign_scope_complete:
                        capacity = service.ledger.remaining_requests // max_attempts
                        per_run_limit = args.match_limit or len(bundle.matches)
                        match_operation = service.sync_match_payloads(
                            bundle,
                            limit=min(per_run_limit, capacity),
                            phase=("primary" if mode != RunMode.REPLAY else None),
                            # A stale scope marker starts a genuine review; partial
                            # retries and unconfirmed automatic-history gaps
                            # reuse previously committed absences (> 72h old).
                            reuse_history_source_gaps=(
                                (
                                    explicit_history
                                    and item.identity not in explicit_gap_records
                                )
                                or (
                                    automatic_catalog
                                    and mode == RunMode.BACKFILL
                                    and automatic_lane == ScopeLane.HISTORY
                                    and (
                                        previous_attempt is None
                                        or previous_attempt.outcome != "source_gap"
                                    )
                                )
                            ),
                        )
                        operations.append(match_operation)
                        scope_operations.append(match_operation)

                    if "teams" in entities:
                        capacity = service.ledger.remaining_requests // max_attempts
                        per_run_limit = args.team_limit or len(bundle.teams)
                        team_operation, player_ids = service.sync_team_snapshots(
                            bundle,
                            limit=min(per_run_limit, capacity),
                            # An advertised team without a global /teams payload is a
                            # fact about the source in ANY season: besides removed
                            # deep-history clubs, current small-cup entrants and
                            # bracket placeholders (e.g. team id -1) never get a page
                            # (#1070: 96 proven null-body teams in latest seasons).
                            # The absence path commits EXCLUDED without tombstoning a
                            # last-good snapshot, so latest seasons are safe too.
                            allow_advertised_absence=True,
                            include_skipped_player_ids=("players" in entities),
                        )
                        operations.append(team_operation)
                        scope_operations.append(team_operation)

                    if "players" in entities:
                        if mode == RunMode.REPLAY:
                            # Raw replay performs no HTTP attempts and resolves each
                            # rotating Next.js target from its durable manifest.  A
                            # network request budget must not truncate a large squad.
                            capacity = len(player_ids)
                            build_reserve = 0
                        else:
                            capacity = service.ledger.remaining_requests // max_attempts
                            build_reserve = 0 if args.next_build_id else max_attempts
                        per_run_limit = args.player_limit or len(player_ids)
                        player_operation = service.sync_player_snapshots(
                            player_ids,
                            build_id=(args.next_build_id or None),
                            limit=min(
                                per_run_limit,
                                max(0, capacity - build_reserve),
                            ),
                        )
                        operations.append(player_operation)
                        scope_operations.append(player_operation)

                context = (item, bundle, scope_operations, player_ids, calendar_unavailable, observed_at)
                if bundle is not None and "matches" in entities and mode != RunMode.REPLAY:
                    if bounded_wave:
                        offset = wave_store.dump(compact_late_bundle(bundle))
                        late_bundles.append(
                            (item, offset, scope_operations, player_ids,
                             calendar_unavailable, observed_at)
                        )
                    else:
                        late_bundles.append(context)
                    # Decide whether to continue primary collection from its own result.
                    # Completion and the attempt journal wait for the late pass.
                    scope_ok = all(op.ok and not _outstanding_targets(op) for op in scope_operations)
                    budget_failure = any(
                        _is_budget_deferral_error(error)
                        for op in scope_operations for error in op.errors
                    )
                else:
                    scope_ok, budget_failure = finalize_scope(*context)

                if (
                    not scope_ok
                    and (
                        service.ledger.remaining_requests < max_attempts
                        or budget_failure
                    )
                    and work_index + 1 < len(work)
                ):
                    deferred = work[work_index + 1 :]
                    work_plan.skipped += len(deferred)
                    work_plan.metadata["budget_deferred_scopes"] = [
                        f"{deferred_item.competition_id}={deferred_item.source_season_key}"
                        for deferred_item in deferred
                    ]
                    work_plan.retryable.append(
                        f"request budget deferred {len(deferred)} remaining scopes"
                    )
                    deferred_at = datetime.now(timezone.utc).replace(tzinfo=None)
                    for deferred_item in deferred:
                        record_automatic_attempt(
                            deferred_item,
                            outcome="deferred",
                            reason="request budget deferred scope",
                            next_retry_at=deferred_at + timedelta(minutes=1),
                        )
                    add_automatic_deferral(
                        kind="budget",
                        target_type="scope",
                        targets=[
                            format_scope_token(
                                deferred_item.competition_id,
                                deferred_item.source_season_key,
                            )
                            for deferred_item in deferred
                        ],
                        reason="request budget deferred scope",
                    )
                    stop_work = True
                    break
                work_index += 1

    if "transfers" in entities:
        if automatic_contract is not None:
            # Журнал трансферов — та же история попыток: ключом идёт стабильная
            # подпись, а в отчёт (selection.transfer_plan_signature) уходит
            # контрактная, которую сверяет приёмка.
            transfer_signature = journal_plan_signature
        else:
            transfer_policy = {
                "window": transfer_window,
                "pagination": "unique_hits",
            }
            transfer_signature = deterministic_plan_signature(
                {"transfers"},
                policy=transfer_policy,
            )
        completed_transfer_ids = set()
        transfer_completion_times = {}
        if mode == RunMode.BACKFILL:
            completed_transfer_ids = service.repository.completed_competition_ids(
                transfer_signature,
            )
        elif mode == RunMode.DAILY:
            transfer_completion_times = service.repository.competition_completion_times(
                transfer_signature
            )
        competition_ids = [
            item.competition.competition_id
            for item in all_candidates
            if item.competition.competition_id not in completed_transfer_ids
        ]
        if mode == RunMode.DAILY:
            competition_ids.sort(
                key=lambda competition_id: (
                    transfer_completion_times.get(competition_id, datetime.min),
                    competition_id,
                )
            )
        profile_validation_deferred = [
            competition_id
            for competition_id in competition_ids
            if competition_id not in freshly_validated_included_ids
        ]
        competition_ids = [
            competition_id
            for competition_id in competition_ids
            if competition_id in freshly_validated_included_ids
        ]
        if args.competition_limit:
            deferred_by_limit = competition_ids[args.competition_limit :]
            competition_ids = competition_ids[: args.competition_limit]
        else:
            deferred_by_limit = []
        transfer_plan = OperationResult(
            "transfer_work_plan",
            attempted=len(competition_ids),
            metadata={
                "plan_signature": transfer_signature,
                "window": transfer_window,
                "already_complete_competitions": len(completed_transfer_ids),
                "daily_completion_timestamps": len(transfer_completion_times),
                "limit_deferred_competition_ids": deferred_by_limit,
                "profile_validation_deferred_competition_ids": (
                    profile_validation_deferred
                ),
            },
        )
        transfer_plan.skipped = len(deferred_by_limit) + len(
            profile_validation_deferred
        )
        operations.append(transfer_plan)
        add_automatic_deferral(
            kind="budget",
            target_type="transfer",
            targets=profile_validation_deferred,
            reason=(
                "competition discovery budget deferred fresh profile "
                "validation for transfer"
            ),
        )
        add_automatic_deferral(
            kind="budget",
            target_type="transfer",
            targets=deferred_by_limit,
            reason="configured competition budget deferred transfer",
        )
        durable_transfer_ids = (
            set(completed_transfer_ids) & set(automatic_contract.included_ids)
            if automatic_contract is not None
            else set(completed_transfer_ids)
        )
        completed_transfer_competition_ids: list[int] = sorted(
            durable_transfer_ids
        )
        for index, competition_id in enumerate(competition_ids):
            observed_at = datetime.now(timezone.utc).replace(tzinfo=None)
            deadline_at = getattr(args, "deadline_at", None)
            if deadline_at is not None and observed_at >= deadline_at:
                deferred = competition_ids[index:]
                transfer_plan.skipped += len(deferred)
                transfer_plan.metadata["deadline_deferred_competition_ids"] = deferred
                add_automatic_deferral(
                    kind="deadline",
                    target_type="transfer",
                    targets=deferred,
                    reason="run deadline deferred transfer",
                )
                break
            capacity = service.ledger.remaining_requests // max_attempts
            max_pages = min(args.transfer_max_pages, capacity)
            if not max_pages:
                deferred = competition_ids[index:]
                transfer_plan.skipped += len(deferred)
                transfer_plan.retryable.append(
                    f"request budget deferred {len(deferred)} transfer streams"
                )
                transfer_plan.metadata["budget_deferred_competition_ids"] = deferred
                add_automatic_deferral(
                    kind="budget",
                    target_type="transfer",
                    targets=deferred,
                    reason="request budget deferred transfer",
                )
                break
            transfer_operation = service.sync_transfers(
                competition_id,
                max_pages=max_pages,
                recent_only=(mode == RunMode.DAILY),
            )
            operations.append(transfer_operation)
            expected_hits = transfer_operation.metadata.get("source_hits")
            observed_events = int(transfer_operation.counts.get("events") or 0)
            tolerated_deficit = int(
                transfer_operation.metadata.get("source_hits_deficit") or 0
            )
            complete_stream = (
                transfer_operation.ok
                and expected_hits is not None
                and observed_events + tolerated_deficit >= int(expected_hits)
            )
            if complete_stream:
                completion = OperationResult(
                    "competition_completion",
                    attempted=1,
                    metadata={
                        "competition_id": competition_id,
                        "window": transfer_window,
                    },
                )
                try:
                    completion.tables.extend(
                        service.record_competition_completion(
                            competition_id,
                            plan_signature=transfer_signature,
                            coverage={
                                "window": transfer_window,
                                "source_hits": int(expected_hits),
                                "observed_events": observed_events,
                                "source_hits_deficit": tolerated_deficit,
                            },
                            counts={"events": observed_events},
                        )
                    )
                    completion.succeeded = 1
                    completion.counts["competitions"] = 1
                    transfer_plan.succeeded += 1
                    completed_transfer_competition_ids.append(competition_id)
                except Exception as exc:
                    completion.errors.append(
                        f"competition {competition_id}: {type(exc).__name__}: {exc}"
                    )
                operations.append(completion)
            else:
                transfer_plan.retryable.append(
                    f"competition {competition_id} transfer stream incomplete"
                )
        # Покрытие трансферов — свойство обязательства, а не одного окна.
        # Под стабильной подписью бэкфил перестал перезабирать уже закрытые
        # потоки, поэтому список этого рана перестал совпадать с included_ids,
        # а приёмка спрашивает именно про них: у дренированной полосы
        # (закрывать нечего, ран зелёный) это дало бы «transfer completion
        # evidence is incomplete». Добираем ранее закрытые, ограничив их
        # текущим контрактом.
        completed_transfer_competition_ids = sorted(
            (set(completed_transfer_competition_ids) | durable_transfer_ids)
            & set(automatic_contract.included_ids)
            if automatic_contract is not None
            else set(completed_transfer_competition_ids) | durable_transfer_ids
        )
    else:
        completed_transfer_competition_ids = []

    for context in late_bundles:
        report_wave_memory()
        item, bundle, scope_operations, player_ids, calendar_unavailable, _ = context
        if bounded_wave:
            bundle = wave_store.load(bundle)
        late_operation = service.sync_match_payloads(
            bundle, phase="late", limit=args.match_limit or None,
        )
        operations.append(late_operation)
        scope_operations.append(late_operation)
        finalize_scope(
            item, bundle, scope_operations, player_ids, calendar_unavailable,
            datetime.now(timezone.utc).replace(tzinfo=None),
        )

    # Доказательства рана — это исходы, которые записал ОН САМ. Раньше здесь
    # перечитывалась карта состояний: под контентной подписью она совпадала с
    # работой рана, под стабильной содержит историю всей полосы, и отчёт начал
    # бы утверждать чужое — отсрочки прошлых окон без оснований в этом ране,
    # состояния скоупов, которых в плане не было.
    run_attempt_outcomes = {
        (int(entry["competition_id"]), str(entry["source_season_key"])): entry
        for entry in attempt_operation.metadata.get("outcomes", ())
        if isinstance(entry, Mapping)
    }
    deferred_scope_targets = {
        target
        for evidence in automatic_deferrals
        if evidence.get("target_type") == "scope"
        for target in evidence.get("targets", [])
    }
    unauthorized_deferred_attempts = False
    # Только исходы ЭТОГО рана: под стабильной журнальной подписью карта
    # состояний хранит историю всей полосы, и отсрочки чужих ранов ушли бы в
    # selection.deferrals как доказательства этого — приёмка справедливо
    # ответила бы «deferral target вне контракта».
    for entry in run_attempt_outcomes.values():
        if entry.get("outcome") != "deferred":
            continue
        token = format_scope_token(
            int(entry["competition_id"]), str(entry["source_season_key"])
        )
        if token in deferred_scope_targets:
            continue
        state_reason = str(entry.get("reason") or "")
        reason = state_reason.casefold()
        if "deadline" in reason:
            kind = "deadline"
        elif "budget" in reason:
            kind = "budget"
        else:
            kind = None
        if kind is None:
            unauthorized_deferred_attempts = True
            continue
        add_automatic_deferral(
            kind=kind,
            target_type="scope",
            targets=[token],
            reason=state_reason,
        )
        deferred_scope_targets.add(token)
    # Четвёртый барьер цвета судит полосу истории по ПРОДВИЖЕНИЮ, а не по
    # размеру плана. Пустой план backfill сам по себе законен: единственный
    # кандидат новейшего цикла может штатно остывать после повтора (барьер
    # planner.py:319-333) — волна 1c53cb66 06.09 краснела именно на этом
    # штатном остывании. Красным полосу делает другое: она давно не закрыла ни
    # одного скоупа при непустой очереди обязательства (#1227, шесть суток
    # слепоты 26.08–01.09). Активностью считаются закрытия (success/source_gap)
    # и кандидаты в дыру источника — источник ответил, полоса работает.
    #
    # Барьер стоит ДО finish(): отчёт волны сериализуется там, а гейт исходов
    # ниже читает те же живые операции — ошибка попадает и в отчёт, и в цвет.
    if automatic_catalog:
        # Пустой список кандидатов — доказанный ноль, а не «неизвестно»: у
        # полной автоматической волны метрика обязана печатать 0, а n/a
        # остаётся усечённому отчёту.
        work_plan.metadata["source_gap_candidate_scopes"] = list(
            source_gap_candidates
        )
        work_plan.metadata["source_parked_scopes"] = list(source_parked_scopes)
        work_plan.metadata["calendar_recheck_scopes"] = list(calendar_recheck_scopes)
    if automatic_catalog and mode == RunMode.BACKFILL:
        lane_closed_now = sum(
            1
            for entry in attempt_operation.metadata.get("outcomes", ())
            if isinstance(entry, Mapping)
            and str(entry.get("outcome")) in {"success", "source_gap"}
        )
        lane_activity_times = [
            _naive_utc(state.last_attempt_at)
            for identity, state in attempt_states.items()
            if identity in obligation_scopes
            and (
                state.outcome in {"success", "source_gap"}
                or (
                    state.outcome == "retryable"
                    and state.reason == _SOURCE_GAP_RETRY_REASON
                )
            )
        ]
        lane_activity_times.extend(
            _naive_utc(completed_at)
            for identity, completed_at in history_completion_times.items()
            if identity in obligation_scopes
        )
        lane_last_activity = max(lane_activity_times, default=None)
        lane_idle = (
            None
            if lane_last_activity is None
            else datetime.now(timezone.utc).replace(tzinfo=None) - lane_last_activity
        )
        lane_idle_hours = (
            None if lane_idle is None else int(lane_idle.total_seconds() // 3600)
        )
        # Работа ЭТОГО рана обнуляет простой: волна, закрывшая скоуп прямо
        # сейчас, не может рапортовать вчерашние часы простоя, а первая волна
        # на пустом журнале — «неизвестно».
        work_plan.metadata["lane_idle_hours"] = (
            0 if (lane_closed_now or source_gap_candidates) else lane_idle_hours
        )
        if (
            pending_candidate_scopes
            and lane_closed_now == 0
            and not source_gap_candidates
            # Пустой журнал (сутки после подъёма PARSER_VERSION) часов не даёт:
            # неизвестность красноты не создаёт — осознанно.
            and lane_idle is not None
            and lane_idle > LANE_STALL_AFTER
        ):
            work_plan.errors.append(
                f"no_progress: history lane closed no scope for "
                f"{lane_idle_hours}h while {len(pending_candidate_scopes)} of "
                f"{len(obligation_scopes)} obligation scopes remain outside the "
                "completion journal"
            )

    report_wave_memory(force=True)
    rc, payload = finish()
    replay_missing_inputs = (
        _replay_missing_raw_evidence(
            operations=operations,
            work_plan=work_plan,
            planned_scopes=planned_scopes,
            completed_scopes=completed_scopes,
            gap_entries=replay_gap_entries,
        )
        if mode == RunMode.REPLAY
        else None
    )
    payload["selection"] = {
        "entities": sorted(entities),
        "explicit_scopes": [
            format_scope_token(competition_id, season)
            for competition_id, season in explicit_scopes
        ],
        "competition_limit": args.competition_limit,
        "season_limit": args.season_limit,
        "scope_plan_signature": scope_plan_signature,
        "planned_scopes": planned_scopes,
        "completed_scopes": completed_scopes,
        "source_gap_scopes": source_gap_scopes,
        "calendar_unavailable_scopes": sorted(calendar_unavailable_scopes),
        "completed_transfer_competition_ids": (completed_transfer_competition_ids),
        "requests_per_minute": args.requests_per_minute,
    }
    if explicit_history and rc != 0:
        # The external driver advances from this list even when rc != 0.
        # In particular, a failed final manifest flush cannot close a unit.
        payload["selection"]["completed_scopes"] = [
            scope for scope in completed_scopes if scope not in source_gap_scopes
        ]
        payload["selection"]["source_gap_scopes"] = []
    if replay_missing_inputs is not None:
        payload["selection"]["replay_missing_player_inputs"] = replay_missing_inputs
    daily_contract = getattr(args, "daily_competition_contract", None)
    if daily_contract:
        payload["selection"]["daily_contract"] = daily_contract["schema"]
        payload["selection"]["competition_scope"] = daily_contract
    if automatic_contract is not None:
        payload["selection"].update(
            {
                "entities": list(automatic_contract.entities),
                "scope_lane": automatic_lane.value,
                "catalog_contract": automatic_contract.as_dict(),
                "catalog_ids": catalog_ids_evidence,
                "catalog_decisions": catalog_decisions_evidence,
                "scope_attempts": [
                    entry for _identity, entry in sorted(run_attempt_outcomes.items())
                ],
                "transfer_plan_signature": (
                    scope_plan_signature if "transfers" in entities else None
                ),
                "deferrals": automatic_deferrals,
            }
        )
        # Гейт судит ран по тому, что сделал он сам. Карта состояний под
        # стабильной подписью — это история всей полосы, включая скоупы, до
        # которых это окно не дошло.
        run_outcome_entries = tuple(
            entry
            for entry in attempt_operation.metadata.get("outcomes", ())
            if isinstance(entry, Mapping)
        )
        run_outcomes = tuple(
            str(entry.get("outcome")) for entry in run_outcome_entries
        )
        # Кандидат в дыру источника записан в журнал как retryable — это верно
        # для планировщика (признание дыры требует второго наблюдения), но для
        # цвета волны это не отказ: источник ответил, и ответил «матчей нет».
        # Красить первую попытку было ложной краснотой (#1255, волна 51dc3d2a
        # 06.09: planned=1, retryable=1, rc=1 при исправном источнике).
        # То же для перепроверки сезона, отложенного источником (#2697), и для
        # повторного «календаря нет» (#2700): исход ожидаемый и говорит о сезоне,
        # а не о ране.
        expected_retry_scopes = (
            set(source_gap_candidates)
            | set(source_parked_scopes)
            | set(calendar_recheck_scopes)
        )
        retryable_attempts = any(
            str(entry.get("outcome")) == "retryable"
            and format_scope_token(
                entry.get("competition_id"), entry.get("source_season_key")
            )
            not in expected_retry_scopes
            for entry in run_outcome_entries
        )
        terminal_attempts = "terminal" in run_outcomes
        # Закрытый скоуп — единственное доказательство, что ран вообще работал.
        # source_gap закрывает скоуп с признанной дырой источника, это тоже
        # продвижение обхода.
        scope_progress = any(
            outcome in {"success", "source_gap"} for outcome in run_outcomes
        )
        # Продвижение рана числом, а не только цветом: цвет отвечает на вопрос
        # «ран сломан?», а мониторингу нужен вопрос «сколько он закрыл из того,
        # что планировал». Один закрытый скоуп из двухсот — формально жёлтый
        # ран, но по этим числам он виден сразу.
        payload["selection"]["scope_outcome_counts"] = {
            outcome: run_outcomes.count(outcome)
            for outcome in sorted(set(run_outcomes))
        }
        payload["selection"]["planned_scope_count"] = len(planned_scopes)
        payload["selection"]["source_gap_candidate_scopes"] = list(
            source_gap_candidates
        )
        payload["selection"]["source_parked_scopes"] = list(source_parked_scopes)
        payload["selection"]["calendar_recheck_scopes"] = list(calendar_recheck_scopes)
        # Отказ отложенного сезона (#2697) и повторный «календаря нет» (#2700) —
        # не доказательство неисправности рана: их операции выпадают из этой
        # проверки целиком.
        expected_season_operations = (
            set(source_parked_scopes) | set(calendar_recheck_scopes)
        )
        unauthorized_operation_retries = any(
            not _is_budget_deferral_error(reason)
            for operation in operations
            if not (
                operation.entity in {"season_bundle", "season_bundle_dependency"}
                and format_scope_token(
                    operation.metadata.get("competition_id"),
                    operation.metadata.get("source_season_key"),
                )
                in expected_season_operations
            )
            for reason in operation.retryable
        )
        hard_failures = any(
            operation.terminal
            or any(
                not _is_budget_deferral_error(error)
                for error in operation.errors
            )
            for operation in operations
        )
        # Непрерывная полоса по автоматическому каталогу физически не может
        # закрыть все ~450 скоупов за одно окно: скоуп, отложенный на повтор
        # (retryable), — это штатное промежуточное состояние обхода, а не отказ
        # рана. Красным ран делают только неустранимые исходы: terminal,
        # жёсткие ошибки операций и отсрочка без бюджетного/дедлайнового
        # основания (последнее — проверка честности доказательств).
        #
        # ВАЖНО: послабление действует только когда ран реально продвинулся.
        # Ран, не закрывший НИ ОДНОГО скоупа и собравший одни повторы (источник
        # лёг, прокси мёртв, сеть отрезана), обязан остаться красным — иначе
        # получается зелёный ран при нулевом сборе, ровно та слепота, из-за
        # которой простой контура дважды находили через сутки.
        no_progress_failure = (
            retryable_attempts or unauthorized_operation_retries
        ) and not scope_progress
        if (
            payload.get("stop_reason") == "ban"
            or terminal_attempts
            or unauthorized_deferred_attempts
            or hard_failures
            or no_progress_failure
        ):
            payload["status"] = "incomplete"
            payload["complete"] = False
            rc = 1
        elif (
            retryable_attempts
            or unauthorized_operation_retries
            or automatic_deferrals
            or source_gap_candidates
            or source_parked_scopes
            or calendar_recheck_scopes
        ):
            payload["status"] = "partial_success"
            payload["complete"] = False
            rc = 0
    return rc, payload


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run source-native FotMob ingestion",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--mode",
        choices=NATIVE_MODES,
        required=True,
        help="Source-native discovery/ingestion mode",
    )
    parser.add_argument(
        "--publication-generation-id",
        default="",
        help="Exact ControlStore publication generation UUID",
    )
    parser.add_argument("--publication-schema", default="")
    parser.add_argument("--publication-source", default="")
    parser.add_argument("--publication-owner", default="")
    parser.add_argument("--publication-data-interval-start", default="")
    parser.add_argument("--publication-data-interval-end", default="")
    parser.add_argument("--publication-runtime-fingerprint", default="")
    parser.add_argument(
        "--run-id",
        default="",
        help="Must be absent or exactly equal the publication generation UUID",
    )
    parser.add_argument(
        "--scope",
        action="append",
        default=[],
        metavar="ID=SEASON",
        help="Exact native scope; repeat or comma-separate (e.g. 47=2025/2026)",
    )
    parser.add_argument(
        "--catalog-contract",
        default="",
        help="Dynamic automatic catalog contract schema",
    )
    parser.add_argument(
        "--daily-contract",
        default="",
        help="Exact admitted daily workload contract schema",
    )
    parser.add_argument(
        "--competition-scope-file",
        default="",
        help="Immutable #930 scope artifact used to derive daily competition IDs",
    )
    parser.add_argument("--competition-scope-sha256", default="")
    parser.add_argument("--competition-ids-sha256", default="")
    parser.add_argument(
        "--source-refresh-profile",
        default="",
        help="Reviewed bounded player source-refresh profile",
    )
    parser.add_argument(
        "--source-refresh-targets-sha256",
        default="",
        help="Exact SHA-256 of the reviewed source-refresh target artifact",
    )
    parser.add_argument(
        "--raw-store-uri",
        default="",
        help="Required in native mode; defaults to FOTMOB_RAW_STORE_URI",
    )
    parser.add_argument("--max-requests", type=int, default=2000)
    parser.add_argument("--max-direct-mib", type=float, default=256.0)
    parser.add_argument("--max-proxy-mib", type=float, default=0.0)
    parser.add_argument("--requests-per-minute", type=int, default=30)
    parser.add_argument("--max-attempts", type=int, default=4)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--commit-batch-size",
        type=int,
        default=50,
        help=(
            "Targets buffered into one Iceberg commit per table. 1 commits "
            "every target separately (one single-row data file per target)."
        ),
    )
    parser.add_argument(
        "--max-buffered-rows",
        type=int,
        default=100_000,
        help=(
            "Physical rows buffered before an early flush. The 20k default "
            "of the repository flushed every ~4 matches once field-inventory "
            "rows piled up, defeating --commit-batch-size. Only effective "
            "with --commit-batch-size > 1 (batch size 1 writes unbuffered)."
        ),
    )
    parser.add_argument(
        "--min-flush-interval-s",
        type=float,
        default=65.0,
        help=(
            "Minimum seconds between two flushes of the same physical table "
            "(N1/N2 table budgets allow <=1 commit/min). 0 disables pacing."
        ),
    )
    parser.add_argument(
        "--field-inventory-sample-rate",
        type=float,
        default=0.01,
        help=(
            "Deterministic sampling rate (0.0-1.0) for recursive "
            "fotmob_field_inventory path scanning in live modes."
        ),
    )
    parser.add_argument(
        "--strict-unknown-paths",
        action="store_true",
        default=False,
        help=(
            "Fail targets on unclassified additive JSON paths instead of "
            "logging a warning and recording them."
        ),
    )
    parser.add_argument("--competition-limit", type=int, default=0)
    parser.add_argument("--season-limit", type=int, default=0)
    parser.add_argument("--match-limit", type=int, default=0)
    parser.add_argument("--match-ids", type=int, nargs="+", default=[])
    parser.add_argument("--team-limit", type=int, default=0)
    parser.add_argument("--player-limit", type=int, default=0)
    parser.add_argument(
        "--next-build-id",
        default="",
        help=(
            "Optional exact FotMob Next build id override; offline replay "
            "normally resolves each player's historical raw target from manifests"
        ),
    )
    parser.add_argument("--transfer-max-pages", type=int, default=250)
    parser.add_argument(
        "--deadline",
        default="",
        help="Cooperative UTC deadline (ISO-8601); remaining scopes are deferred",
    )
    parser.add_argument(
        "--output",
        type=str,
        default="",
        help="Atomic report path; default is run-specific under /tmp",
    )
    parser.add_argument(
        "--entities",
        type=str,
        default="",
        help="Comma-separated source-native entity subset",
    )
    return parser


def _validate_args(
    parser: argparse.ArgumentParser, args
) -> dict[str, Any] | None:
    if getattr(args, "match_ids", None):
        if any(value <= 0 for value in args.match_ids):
            parser.error("--match-ids must contain positive IDs")
        if args.mode not in {"daily", "refresh", "backfill", "replay"} or getattr(args, "catalog_contract", ""):
            parser.error("--match-ids requires an explicit non-catalog ingest mode")
    positive = {
        "--max-requests": args.max_requests,
        "--max-direct-mib": args.max_direct_mib,
        "--requests-per-minute": args.requests_per_minute,
        "--max-attempts": args.max_attempts,
        "--workers": args.workers,
        "--commit-batch-size": args.commit_batch_size,
        "--transfer-max-pages": args.transfer_max_pages,
        "--max-buffered-rows": args.max_buffered_rows,
    }
    for name, value in positive.items():
        if value <= 0:
            parser.error(f"{name} must be positive")
    if not 0.0 <= args.field_inventory_sample_rate <= 1.0:
        parser.error("--field-inventory-sample-rate must be between 0.0 and 1.0")
    for name, value in {
        "--competition-limit": args.competition_limit,
        "--season-limit": args.season_limit,
        "--match-limit": args.match_limit,
        "--team-limit": args.team_limit,
        "--player-limit": args.player_limit,
        "--max-proxy-mib": args.max_proxy_mib,
    }.items():
        if value < 0:
            parser.error(f"{name} must be non-negative")
    if args.max_proxy_mib != 0:
        parser.error("--max-proxy-mib must remain 0 for the direct-only pipeline")
    if not math.isfinite(args.min_flush_interval_s) or args.min_flush_interval_s < 0:
        parser.error("--min-flush-interval-s must be a finite non-negative number")
    if args.next_build_id and not re.fullmatch(r"[A-Za-z0-9_-]+", args.next_build_id):
        parser.error("--next-build-id contains unsupported characters")
    if args.workers > 16:
        parser.error("--workers must be <= 16")
    args.deadline_at = None
    if args.deadline:
        try:
            deadline = datetime.fromisoformat(str(args.deadline).replace("Z", "+00:00"))
        except ValueError:
            parser.error("--deadline must be an ISO-8601 timestamp")
        if deadline.tzinfo is None or deadline.utcoffset() is None:
            parser.error("--deadline must include a UTC offset")
        deadline = deadline.astimezone(timezone.utc).replace(tzinfo=None)
        args.deadline_at = deadline
    automatic_catalog = bool(str(args.catalog_contract or "").strip())
    if automatic_catalog and args.catalog_contract != "fotmob-catalog-v1":
        parser.error("--catalog-contract must be fotmob-catalog-v1")
    try:
        source_refresh = _load_source_refresh_contract(args)
    except ValueError as exc:
        parser.error(f"invalid FotMob source-refresh profile: {exc}")
    if source_refresh is not None:
        from scrapers.fotmob.source_refresh import (
            PLAYER_SOURCE_REFRESH_MAX_DIRECT_MIB,
            PLAYER_SOURCE_REFRESH_MAX_REQUESTS,
        )

        literal_entities = frozenset(
            item.strip().casefold()
            for item in str(args.entities or "").split(",")
            if item.strip()
        )
        violations = []
        if automatic_catalog:
            violations.append("catalog contract must be empty")
        if args.mode != "backfill":
            violations.append("mode must be backfill")
        if _parse_scopes(args.scope):
            violations.append("exact season scope must be empty")
        if literal_entities != frozenset({"players"}):
            violations.append("entities must be exactly players")
        if any(
            value != 0
            for value in (
                args.competition_limit,
                args.season_limit,
                args.match_limit,
                args.team_limit,
                args.player_limit,
            )
        ):
            violations.append("all planner limits must be zero")
        if args.next_build_id:
            violations.append("Next build override must be empty")
        if args.max_requests != PLAYER_SOURCE_REFRESH_MAX_REQUESTS:
            violations.append("request budget")
        if args.max_direct_mib != PLAYER_SOURCE_REFRESH_MAX_DIRECT_MIB:
            violations.append("direct-byte budget")
        if args.max_attempts != 4:
            violations.append("max attempts")
        if args.requests_per_minute != 30:
            violations.append("request rate")
        if violations:
            parser.error(
                "invalid FotMob source-refresh execution: " + ", ".join(violations)
            )
    args.source_refresh_contract = source_refresh
    daily_contract_fields = (
        args.daily_contract,
        args.competition_scope_file,
        args.competition_scope_sha256,
        args.competition_ids_sha256,
    )
    if args.mode == TRANSFER_MODE:
        violations = []
        if args.catalog_contract != "fotmob-catalog-v1":
            violations.append("automatic catalog contract required")
        if _parse_native_entities(args.entities) != frozenset({"transfers"}):
            violations.append("entities must be exactly transfers")
        if (
            source_refresh is not None
            or any(daily_contract_fields)
            or _parse_scopes(args.scope)
        ):
            violations.append("other profiles and exact scopes must be empty")
        if any(
            (
                args.competition_limit,
                args.season_limit,
                args.match_limit,
                args.team_limit,
                args.player_limit,
            )
        ):
            violations.append("all planner limits must be zero")
        if (
            args.max_requests != TRANSFER_MAX_REQUESTS
            or args.max_direct_mib != TRANSFER_MAX_DIRECT_MIB
        ):
            violations.append("transfer daily budget")
        if (
            args.requests_per_minute != TRANSFER_RPM
            or args.max_attempts != 4
            or args.workers != 4
        ):
            violations.append("transfer request rate/attempts/workers")
        if args.next_build_id:
            violations.append("Next build override must be empty")
        if (
            args.deadline_at is None
            or args.deadline_at.time() != datetime.min.replace(hour=2).time()
        ):
            violations.append("transfer deadline must be 02:00 UTC")
        if violations:
            parser.error("invalid FotMob transfer collector: " + ", ".join(violations))
    if args.mode == PLAYER_COLLECTOR_MODE:
        literal_entities = tuple(
            sorted(
                {
                    item.strip().casefold()
                    for item in str(args.entities or "").split(",")
                    if item.strip()
                }
            )
        )
        violations = []
        if automatic_catalog:
            violations.append("catalog contract must be empty")
        if source_refresh is not None:
            violations.append("source refresh must be empty")
        if any(daily_contract_fields):
            violations.append("daily contract fields must be empty")
        if _parse_scopes(args.scope):
            violations.append("exact season scope must be empty")
        if literal_entities != PLAYER_COLLECTOR_ENTITIES:
            violations.append("entities must be exactly players")
        if any(
            value != 0
            for value in (
                args.competition_limit,
                args.season_limit,
                args.match_limit,
                args.team_limit,
            )
        ):
            violations.append("non-player planner limits must be zero")
        if args.player_limit != PLAYER_COLLECTOR_PLAYER_LIMIT:
            violations.append("player limit")
        if args.max_requests != PLAYER_COLLECTOR_MAX_REQUESTS:
            violations.append("request budget")
        if args.max_direct_mib != PLAYER_COLLECTOR_MAX_DIRECT_MIB:
            violations.append("direct-byte budget")
        if args.requests_per_minute != PLAYER_COLLECTOR_REQUESTS_PER_MINUTE:
            violations.append("request rate")
        if args.max_attempts != 4:
            violations.append("max attempts")
        if args.workers != 4:
            violations.append("workers")
        if args.next_build_id:
            violations.append("Next build override must be empty")
        if args.deadline and (
            args.deadline_at is None
            or args.deadline_at.time() != PLAYER_COLLECTOR_DEADLINE
        ):
            violations.append("player collector deadline must be empty or 19:15 UTC")
        if violations:
            parser.error(
                "invalid FotMob player collector: " + ", ".join(violations)
            )
    if args.mode == HEATMAP_COLLECTOR_MODE:
        literal_entities = tuple(
            sorted(
                {
                    item.strip().casefold()
                    for item in str(args.entities or "").split(",")
                    if item.strip()
                }
            )
        )
        violations = []
        if automatic_catalog:
            violations.append("catalog contract must be empty")
        if source_refresh is not None:
            violations.append("source refresh must be empty")
        if any(daily_contract_fields):
            violations.append("daily contract fields must be empty")
        if _parse_scopes(args.scope):
            violations.append("exact season scope must be empty")
        if literal_entities != HEATMAP_COLLECTOR_ENTITIES:
            violations.append("entities must be exactly heatmaps")
        if any(
            value != 0
            for value in (
                args.competition_limit,
                args.season_limit,
                args.team_limit,
                args.player_limit,
            )
        ):
            violations.append("non-match planner limits must be zero")
        if args.match_limit != HEATMAP_COLLECTOR_MATCH_LIMIT:
            violations.append("match limit")
        if args.max_requests != HEATMAP_COLLECTOR_MAX_REQUESTS:
            violations.append("request budget")
        if args.max_direct_mib != HEATMAP_COLLECTOR_MAX_DIRECT_MIB:
            violations.append("direct-byte budget")
        if args.requests_per_minute != HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE:
            violations.append("request rate")
        if args.max_attempts != 4:
            violations.append("max attempts")
        if args.workers != 4:
            violations.append("workers")
        if args.next_build_id:
            violations.append("Next build override must be empty")
        if args.deadline and (
            args.deadline_at is None
            or args.deadline_at.time() != HEATMAP_COLLECTOR_DEADLINE
        ):
            violations.append("heatmap collector deadline must be empty or 19:15 UTC")
        if violations:
            parser.error(
                "invalid FotMob heatmap collector: " + ", ".join(violations)
            )
    if automatic_catalog:
        violations = []
        if any(daily_contract_fields):
            violations.append("legacy daily contract fields must be empty")
        if _parse_scopes(args.scope):
            violations.append("automatic exact season scope must be empty")
        if args.mode not in {"daily", "refresh", "backfill", TRANSFER_MODE}:
            violations.append("mode must be daily, refresh, backfill, or transfers")
        if args.competition_limit:
            violations.append("competition limit must be zero")
        if violations:
            parser.error(
                "invalid FotMob automatic catalog profile: " + ", ".join(violations)
            )
        args.daily_competition_contract = None
        args.daily_competition_ids = ()
    elif args.mode == "daily":
        from utils.fotmob_publication import (
            FOTMOB_DAILY_COMPETITION_IDS_SHA256,
            FOTMOB_DAILY_CONTRACT_SCHEMA,
            FOTMOB_DAILY_ENTITIES,
            FOTMOB_DAILY_MAX_DIRECT_MIB,
            FOTMOB_DAILY_MAX_REQUESTS,
            FOTMOB_DAILY_REQUESTS_PER_MINUTE,
            FOTMOB_DAILY_SCOPE_FILE,
            FOTMOB_DAILY_SCOPE_SHA256,
            load_fotmob_daily_competition_contract,
        )

        violations = []
        if args.daily_contract != FOTMOB_DAILY_CONTRACT_SCHEMA:
            violations.append("daily contract schema")
        if args.competition_scope_file != FOTMOB_DAILY_SCOPE_FILE:
            violations.append("daily scope path")
        if args.competition_scope_sha256 != FOTMOB_DAILY_SCOPE_SHA256:
            violations.append("daily scope SHA")
        if args.competition_ids_sha256 != FOTMOB_DAILY_COMPETITION_IDS_SHA256:
            violations.append("daily competition ID SHA")
        if _parse_scopes(args.scope):
            violations.append("daily exact season scope must be empty")
        if _parse_native_entities(args.entities) != frozenset(FOTMOB_DAILY_ENTITIES):
            violations.append("daily entities")
        if args.max_requests != FOTMOB_DAILY_MAX_REQUESTS:
            violations.append("daily request budget")
        if args.max_direct_mib != FOTMOB_DAILY_MAX_DIRECT_MIB:
            violations.append("daily direct-byte budget")
        if args.requests_per_minute != FOTMOB_DAILY_REQUESTS_PER_MINUTE:
            violations.append("daily request rate")
        if args.competition_limit != 0 or args.season_limit != 0:
            violations.append("daily planner limits")
        if violations:
            parser.error(
                "invalid FotMob production daily profile: " + ", ".join(violations)
            )
        try:
            contract = load_fotmob_daily_competition_contract(
                args.competition_scope_file,
                scope_sha256=args.competition_scope_sha256,
                competition_ids_sha256=args.competition_ids_sha256,
            )
        except ValueError as exc:
            parser.error(f"invalid FotMob production daily scope: {exc}")
        args.daily_competition_contract = contract
        args.daily_competition_ids = tuple(contract["competition_ids"])
    else:
        if any(daily_contract_fields):
            parser.error("daily competition contract is valid only in daily mode")
        args.daily_competition_contract = None
        args.daily_competition_ids = ()
    try:
        publication = _publication_from_args(args)
    except Exception as exc:
        parser.error(f"invalid FotMob publication: {exc}")
    if (
        publication is not None
        and args.run_id
        and args.run_id != publication["generation_id"]
    ):
        parser.error("--run-id must exactly equal --publication-generation-id")
    return publication


def _sigterm_to_exception(signum, frame):
    """Escape ordinary failure handlers, including finish() and Trino retries."""

    global _TERM_REQUESTED
    if _TERM_REQUESTED:
        return  # diagnostic abort must survive a repeated TERM; KILL stays final
    _TERM_REQUESTED = True
    service = _ACTIVE_NATIVE_SERVICE
    if service is not None:
        try:
            service.cancel()
        except Exception:
            logger.warning("FotMob transport cancellation failed")
        writer = getattr(service.repository, "writer", None)
        manager = getattr(writer, "_trino_manager", None)
        cancel_query = getattr(manager, "cancel_active_query", None)
        if cancel_query is not None:
            try:
                cancel_query()
            except Exception:
                logger.warning("FotMob SQL cancellation failed")
    raise FotMobTerminated(f"terminated by signal {signum}")


def _abort_native(reason: str) -> None:
    service = _ACTIVE_NATIVE_SERVICE
    if service is None:
        return
    try:
        service.repository.abort(reason)
    except Exception:
        logger.exception("FotMob interruption diagnostic could not be persisted")


def _failure_payload(args, exc: BaseException) -> dict[str, Any]:
    return {
        "run_id": args.run_id,
        "mode": args.mode,
        "status": "incomplete",
        "complete": False,
        "tables": [],
        "rows": {},
        "errors": [f"{type(exc).__name__}: {exc}"],
    }


def _run_native_unfenced(args) -> tuple[int, dict[str, Any]]:
    """Run ingestion with salvage-flush failure handling and no DB guard.

    Ceremony-free runs (no publication identity) call this directly;
    guarded runs wrap it in ``_run_native_under_fence``.
    """

    try:
        return _run_native(args)
    except FotMobTerminated as exc:
        _abort_native(str(exc))
        return 1, _failure_payload(args, exc)
    except WriterLockBusy as exc:
        # Спасать нечем: права записи нет, и salvage-flush только повторил бы
        # ожидание замка. Класс отказа обязан доехать до верхнеуровневых
        # `errors[]` — по нему драйвер кампании отличает уступку от неудачи.
        logger.error("FotMob bronze writer lock unavailable: %s", exc)
        return 1, _failure_payload(args, exc)
    except WaveStoreError as exc:
        # A local spool failure is not a FotMob observation: it escaped every
        # per-target handler, so only salvage what was really collected.
        logger.error("FotMob wave spool failure: %s", exc)
        _salvage_flush()
        return 1, _failure_payload(args, exc)
    except (ValueError, RuntimeError) as exc:
        logger.error("FotMob runner configuration/runtime failure: %s", exc)
        _salvage_flush()
        return 1, _failure_payload(args, exc)
    except Exception as exc:
        logger.exception("Unexpected FotMob runner failure")
        _salvage_flush()
        return 1, _failure_payload(args, exc)


def _run_native_under_fence(
    args,
    publication: Mapping[str, Any],
) -> tuple[int, dict[str, Any]]:
    """Run ingestion and every salvage write inside the active DB guard."""

    _attest_native_runtime(args, publication)
    with _native_writer_fence(publication):
        try:
            return _run_native_unfenced(args)
        finally:
            # Every normal and salvage write has finished, but the DB guard is
            # still held. Drift here turns the run red before publication can
            # leave the writing phase.
            _attest_native_runtime(args, publication)


def main():
    # ``main`` is normally one-shot, but tests and embedded invocations can
    # call it repeatedly in one interpreter. A late TERM must never cancel a
    # completed prior run.
    global _TERM_REQUESTED
    _TERM_REQUESTED = False
    _deactivate_native_service()
    parser = _argument_parser()
    args = parser.parse_args()
    try:
        environment_scopes = _scope_groups_from_environment()
    except ValueError as exc:
        parser.error(f"invalid {FOTMOB_SCOPE_JSON_ENV}: {exc}")
    if args.scope and environment_scopes:
        parser.error("--scope and FOTMOB_SCOPE_JSON cannot both be supplied")
    if environment_scopes:
        args.scope = environment_scopes
    publication = _validate_args(parser, args)
    if publication is not None:
        args.publication_generation_id = publication["generation_id"]
        args.run_id = publication["generation_id"]
    else:
        # A ceremony-disabled stub still names the run — keep it as the run id
        # so retries stay idempotent — but it is NOT a writer generation: no
        # fence is acquired for it, so ``_run_native`` must not go looking for
        # an active guard that by design never exists.
        args.run_id = args.run_id or (
            str(args.publication_generation_id or "").strip() or None
        )
        args.publication_generation_id = None
    output = args.output or f"/tmp/fotmob_result_{_safe_run_id(args.run_id)}.json"
    try:
        signal.signal(signal.SIGTERM, _sigterm_to_exception)
    except ValueError:
        pass  # not in the main thread (unit-test harness) — keep default
    try:
        # Замок писателя больше не охватывает ран: его берёт репозиторий на
        # время каждой физической записи (см. `_writer_lock` и `write_guard` в
        # `_build_native_service`). Захват на весь ран отдавал кампании истории
        # только промежутки между волнами.
        if publication is None:
            # Ceremony-free run: no ControlStore guard and no attestation,
            # exactly the pre-#995 runner semantics.
            rc, payload = _run_native_unfenced(args)
        else:
            rc, payload = _run_native_under_fence(args, publication)
    except FotMobTerminated as exc:
        payload = _failure_payload(args, exc)
        rc = 1
    except Exception as exc:
        # Guard acquisition/validation failed before the service was built.
        # Do not salvage-flush here: there is no publication authority.
        logger.error("FotMob native writer fence failed: %s", exc)
        payload = _failure_payload(args, exc)
        rc = 1
    _deactivate_native_service()
    logger.info("FotMob wave metrics: %s", _wave_metrics_line(payload, rc))
    _write_json_atomic(output, payload)
    logger.info("FotMob report: %s", output)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return rc


if __name__ == "__main__":
    sys.exit(main())
