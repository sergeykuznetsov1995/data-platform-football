"""Pure scheduling policy for the single isolated FotMob owner.

The scheduler state is deliberately tiny and JSON round-trippable so Airflow
can persist it in one Variable.  Selection itself has no Airflow dependency;
that keeps the daily reservation and fair background alternation testable.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from enum import Enum
from typing import Any, Mapping

from scrapers.fotmob.heatmap_collector import (
    HEATMAP_COLLECTOR_DEADLINE,
    HEATMAP_COLLECTOR_ENTITIES,
    HEATMAP_COLLECTOR_MATCH_LIMIT,
    HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
    HEATMAP_COLLECTOR_MAX_REQUESTS,
    HEATMAP_COLLECTOR_MODE,
    HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
)
from scrapers.fotmob.player_collector import (
    PLAYER_COLLECTOR_DEADLINE,
    PLAYER_COLLECTOR_ENTITIES,
    PLAYER_COLLECTOR_MAX_DIRECT_MIB,
    PLAYER_COLLECTOR_MAX_REQUESTS,
    PLAYER_COLLECTOR_MODE,
    PLAYER_COLLECTOR_PLAYER_LIMIT,
    PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
)
from scrapers.fotmob.transfers import (
    TRANSFER_MAX_DIRECT_MIB,
    TRANSFER_MAX_REQUESTS,
    TRANSFER_RPM,
)
from utils.fotmob_publication import (
    FOTMOB_CATALOG_CONTRACT_SCHEMA,
    FOTMOB_DAILY_ENTITIES,
)


UTC = timezone.utc


def _earlier(moment: time, delta: timedelta) -> time:
    """Сдвинуть настенное время назад внутри одних суток."""

    return (datetime.combine(date(1970, 1, 1), moment, tzinfo=UTC) - delta).time()


DAILY_WINDOW_START = time(14, 0)
# #1282: окно старта дневной полосы было ровно час (14:00–15:00), и затянувшийся фон
# съедал его целиком. Замер 08–15.09: фоновая волна кончалась в 14:03–14:23 (хвост
# доскрапа и Silver ~16 мин), дневной полосы не было в 3 сутках из 8. Окно старта тянем
# до 19:00, но не дальше: волна, рождённая в 19:45+, держала бы контур занятым в окне
# ночной доставки (19:45–23:20 UTC) — ночь без доставки и без возможности отката.
DAILY_WINDOW_END = time(19, 0)
# Дневная полоса была прибита к когорте из 21 турнира и укладывалась в минуты, поэтому
# кооперативного дедлайна не имела. Под автоматическим каталогом она обходит весь каталог,
# и единственным ограничителем оставался жёсткий execution_timeout ребёнка — то есть
# SIGTERM и красный ран вместо мягкой отсрочки (deferred → partial_success).
DAILY_DEADLINE = time(21, 0)
# Самый поздний допустимый старт дневной полосы обязан сохранять запас до её дедлайна,
# иначе позднее окно старта рождает волну-огрызок. Инвариант закреплён тестом
# test_late_daily_still_has_runway_before_its_deadline.
MIN_DAILY_RUNWAY = timedelta(minutes=120)

# 03:00–05:00 МСК: отдельный бюджет трансферов расходуется до обхода матчей.
# Последний короткий остаток окна не должен запускать заведомо пустую волну.
TRANSFER_WINDOW_START = time(0, 0)
TRANSFER_DEADLINE = time(2, 0)
MIN_TRANSFER_RUNWAY = timedelta(minutes=15)
TRANSFER_HOLD_START = _earlier(TRANSFER_DEADLINE, MIN_TRANSFER_RUNWAY)

# Паспорта недостающих игроков собираются после завершения daily в том же дневном
# окне, с запасом до ночного окна доставки (19:45 UTC).
PLAYERS_DEADLINE = PLAYER_COLLECTOR_DEADLINE
MIN_PLAYERS_RUNWAY = timedelta(minutes=45)
PLAYERS_HOLD_START = _earlier(PLAYERS_DEADLINE, MIN_PLAYERS_RUNWAY)

# Тепловые карты завершённых матчей собираются после завершения daily и players в том же
# дневном окне (строго без Trino), с запасом до ночного окна доставки (19:45 UTC).
HEATMAPS_DEADLINE = HEATMAP_COLLECTOR_DEADLINE
MIN_HEATMAPS_RUNWAY = timedelta(minutes=45)
HEATMAPS_HOLD_START = _earlier(HEATMAPS_DEADLINE, MIN_HEATMAPS_RUNWAY)

# Жёсткий стоп фона — это дедлайн и разбег, а не убийство живой волны: убитая волна
# красит ран, автомат доставки трактует красноту как повод откатить пин, а буфер пачки
# может разойтись с таблицей. Поэтому фон обязан САМ успеть закончиться до начала
# дневного окна: его кооперативный дедлайн отстоит от 14:00 на наблюдаемый хвост
# (доскрап + Silver, замер 08–15.09: 18–38 мин) с запасом.
BACKGROUND_TAIL_ALLOWANCE = timedelta(minutes=45)
BACKGROUND_DEADLINE = _earlier(DAILY_WINDOW_START, BACKGROUND_TAIL_ALLOWANCE)
# Фоновая волна без минимального разбега — огрызок: она не успевает закрыть ни одного
# скоупа и при lane_idle > 36 ч краснеет с ошибкой раннера no_progress (E4), а красная
# волна сразу после ночной доставки означает автооткат пина.
MIN_BACKGROUND_RUNWAY = timedelta(minutes=90)
BACKGROUND_HOLD_START = _earlier(BACKGROUND_DEADLINE, MIN_BACKGROUND_RUNWAY)

# До #1282 следующая волна стартовала через 17–70 с после красной и повторяла тот же
# отказ. Пауза одинакова для всех полос: 15 мин почти не отличались бы от нынешней
# минуты при серии красных, 60 мин съедали бы окно.
FAILURE_BACKOFF = timedelta(minutes=30)

# execution_timeout задачи scrape_fotmob_data в dag_ingest_fotmob. Продублирован здесь
# намеренно: от него считается достижимость потолков запросов, а тест
# test_lane_request_caps_are_reachable сверяет копию с оригиналом.
#
# Обязан быть длиннее самого широкого окна полосы. Регрессия 2026-08-12: при 8 часах
# фоновая волна, стартующая в 00:00, умирала по AirflowTaskTimeout в 08:00 — за 5 ч 45 мин
# до собственного дедлайна 13:45. Следствия шире потерянного окна: жёсткий SIGTERM
# вместо мягкой отсрочки красит ран, поэтому не закрывается публикация, не триггерится
# silver и не выполняется advance_after_success — курсор полос стоит, BACKFILL не
# наступает никогда.
CHILD_TIMEOUT_MINUTES = 15 * 60


class FotMobLane(str, Enum):
    """The mutually exclusive workloads owned by the scheduler."""

    TRANSFERS = "transfers"
    DAILY = "daily"
    PLAYERS = PLAYER_COLLECTOR_MODE
    HEATMAPS = HEATMAP_COLLECTOR_MODE
    REFRESH = "refresh"
    BACKFILL = "backfill"


BACKGROUND_LANES = frozenset({FotMobLane.REFRESH, FotMobLane.BACKFILL})


@dataclass(frozen=True, slots=True)
class FotMobSchedulerState:
    """Durable cursor changed only after a successful child publication."""

    next_background_lane: FotMobLane
    daily_date: date | None
    generation: int
    updated_at: datetime

    @classmethod
    def initial(cls) -> "FotMobSchedulerState":
        return cls(
            next_background_lane=FotMobLane.REFRESH,
            daily_date=None,
            generation=0,
            updated_at=datetime(1970, 1, 1, tzinfo=UTC),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "next_background_lane": self.next_background_lane.value,
            "daily_date": self.daily_date.isoformat() if self.daily_date else None,
            "generation": self.generation,
            "updated_at": _as_utc(self.updated_at).isoformat(),
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "FotMobSchedulerState":
        if not isinstance(value, Mapping):
            raise ValueError("FotMob scheduler state must be an object")
        expected = {
            "next_background_lane",
            "daily_date",
            "generation",
            "updated_at",
        }
        if set(value) != expected:
            raise ValueError("FotMob scheduler state has an unexpected shape")
        try:
            lane = FotMobLane(str(value["next_background_lane"]))
        except ValueError as exc:
            raise ValueError("FotMob scheduler background lane is invalid") from exc
        if lane not in BACKGROUND_LANES:
            raise ValueError("FotMob scheduler background lane must be refresh/backfill")
        raw_date = value["daily_date"]
        if raw_date is None:
            parsed_date = None
        elif isinstance(raw_date, str) and raw_date:
            try:
                parsed_date = date.fromisoformat(raw_date)
            except ValueError as exc:
                raise ValueError("FotMob scheduler daily date is invalid") from exc
        else:
            raise ValueError("FotMob scheduler daily date is invalid")
        generation = value["generation"]
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 0:
            raise ValueError("FotMob scheduler generation must be non-negative")
        try:
            updated_at = datetime.fromisoformat(str(value["updated_at"]))
        except ValueError as exc:
            raise ValueError("FotMob scheduler updated_at is invalid") from exc
        return cls(
            next_background_lane=lane,
            daily_date=parsed_date,
            generation=generation,
            updated_at=_as_utc(updated_at),
        )


@dataclass(frozen=True, slots=True)
class LaneDecision:
    lane: FotMobLane | None
    reason: str


def _as_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("FotMob scheduler timestamps must be timezone-aware")
    return value.astimezone(UTC)


def choose_lane(
    now_utc: datetime,
    state: FotMobSchedulerState,
    child_running: bool,
    *,
    transfers_done_today: bool = False,
    transfers_budget_exhausted: bool = False,
    refresh_done_today: bool = False,
    players_done_today: bool = False,
    heatmaps_done_today: bool = False,
    last_failure_ended_at: datetime | None = None,
) -> LaneDecision:
    """Choose one workload without mutating the durable cursor.

    Факты трансферов приходят из их суточного журнала, а не статуса DagRun.
    ``refresh_done_today`` и ``last_failure_ended_at`` — наблюдения из метабазы, а не
    поля состояния: форма Variable ``fotmob.scheduler.state.v1`` (четыре ключа) —
    контракт отката пином, и пятый ключ сделал бы откат невозможным.

    Оговорка: дневная полоса теперь может быть выбрана повторно в те же сутки (после
    паузы за красной волной). При включённой церемонии публикации это дало бы тот же
    ``generation_id`` — идентичность считается от суточной границы 14:00. В боевом
    изолированном контуре церемония выключена, и идентификатор поколения включает
    ``run_id`` пятиминутного тика владельца, поэтому повтор уникален.
    """

    now = _as_utc(now_utc)
    if child_running:
        return LaneDecision(None, "ingest_child_running")
    if (
        last_failure_ended_at is not None
        and now < _as_utc(last_failure_ended_at) + FAILURE_BACKOFF
    ):
        return LaneDecision(None, "failure_backoff")

    wall_time = now.time().replace(tzinfo=None)
    if (
        TRANSFER_WINDOW_START <= wall_time < TRANSFER_HOLD_START
        and not transfers_done_today
        and not transfers_budget_exhausted
    ):
        return LaneDecision(FotMobLane.TRANSFERS, "transfers_daily_guarantee")
    if BACKGROUND_HOLD_START <= wall_time < DAILY_WINDOW_START:
        return LaneDecision(None, "daily_window_approaching")
    if DAILY_WINDOW_START <= wall_time < DAILY_WINDOW_END:
        if state.daily_date == now.date():
            if not players_done_today and wall_time < PLAYERS_HOLD_START:
                return LaneDecision(FotMobLane.PLAYERS, "players_daily_guarantee")
            if not heatmaps_done_today and wall_time < HEATMAPS_HOLD_START:
                return LaneDecision(FotMobLane.HEATMAPS, "heatmaps_daily_guarantee")
            return LaneDecision(None, "daily_already_completed")
        return LaneDecision(FotMobLane.DAILY, "daily_window")
    if wall_time >= DAILY_WINDOW_END:
        return LaneDecision(None, "background_window_closed")
    if not refresh_done_today:
        # Курсор полос честен только в среднем: замер 08–15.09 показал refresh в 5
        # сутках из 8. Суточная гарантия заводит его независимо от курсора, а после
        # успеха advance_after_success отдаёт остаток дня истории.
        return LaneDecision(FotMobLane.REFRESH, "refresh_daily_guarantee")
    return LaneDecision(state.next_background_lane, "background_fair_turn")


def advance_after_success(
    state: FotMobSchedulerState,
    lane: FotMobLane,
    completed_at: datetime,
    *,
    daily_date: date | None = None,
) -> FotMobSchedulerState:
    """Return the next durable state after one successful publication."""

    completed = _as_utc(completed_at)
    normalized_lane = FotMobLane(lane)
    next_lane = state.next_background_lane
    last_daily = state.daily_date
    if normalized_lane is FotMobLane.DAILY:
        last_daily = daily_date or completed.date()
    elif normalized_lane is FotMobLane.REFRESH:
        next_lane = FotMobLane.BACKFILL
    elif normalized_lane is FotMobLane.BACKFILL:
        next_lane = FotMobLane.REFRESH
    return FotMobSchedulerState(
        next_background_lane=next_lane,
        daily_date=last_daily,
        generation=state.generation + 1,
        updated_at=completed,
    )


# 2026-08-10/11: потолки пересчитаны под автоматический каталог #1149.
#
# Прежние (10_000/512, 15_000/1_024, 10_000/512) рассчитаны на когорту из 21 турнира;
# автоматический каталог расширяет её до ~460 мужских турниров (замер 11.08: 559 записей
# competition_profile за один обход) при ~44 запросах на турнир, то есть полный оборот
# стоит ~20k запросов и упирался бы в 'request budget exceeded' на первой же волне.
#
# ПОТОЛОК ЗАПРОСОВ ОБЯЗАН БЫТЬ ДОСТИЖИМ внутри своего ограничителя времени, иначе он
# декоративен: остановить ран станет нечему, и вместо мягкой бюджетной отсрочки
# (её приёмка трактует как partial_success) ран будет убит по execution_timeout —
# SIGTERM, status=incomplete, красный ран. Именно это ломала первая редакция патча
# с потолком 80_000: при 60 rpm за 8 часов физически выдаётся не больше 28_800.
# Инвариант проверяется тестом test_lane_request_caps_are_reachable.
#
# Достижимый максимум = rpm × min(окно полосы, CHILD_TIMEOUT_MINUTES):
#   DAILY    60 × min(14:00→21:00 = 420, 480) = 25_200 → берём 24_000
#   REFRESH  60 × min(00:00→13:45 = 825, 480) = 28_800 → берём 27_000
#   BACKFILL 45 × min(825, 480)               = 21_600 → берём 20_000
#
# Потолок байт — предохранитель от аномальных payload'ов, а не механизм темпа: при
# замеренных ~12 КиБ на запрос (дневной ран 09.08: 913 запросов / 10,7 МиБ) он держит
# примерно четырёхкратный запас и в норме не срабатывает. Это осознанно.
#
# Окно полосы считается от самого раннего допустимого старта: у дневной полосы,
# стартовавшей поздно (#1282 растянул окно старта до 19:00), потолок запросов
# декоративен — останов ей даёт кооперативный дедлайн DAILY_DEADLINE.
#
# rpm НЕ поднимаем — темп обращений к источнику прежний.
_LANE_CAPS = {
    FotMobLane.TRANSFERS: (
        TRANSFER_MAX_REQUESTS,
        TRANSFER_MAX_DIRECT_MIB,
        TRANSFER_RPM,
    ),
    # 3_000 при 30 rpm (100 мин) покрывает 1 800 карточек с ретраями; при позднем старте
    # после 17:35 UTC скрапер мягко останавливается по кооперативному дедлайну 19:15 UTC.
    FotMobLane.PLAYERS: (
        PLAYER_COLLECTOR_MAX_REQUESTS,
        PLAYER_COLLECTOR_MAX_DIRECT_MIB,
        PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
    ),
    # 3_000 при 30 rpm покрывает 1 800 тепловых карт с ретраями; при позднем старте
    # скрапер мягко останавливается по кооперативному дедлайну 19:15 UTC.
    FotMobLane.HEATMAPS: (
        HEATMAP_COLLECTOR_MAX_REQUESTS,
        HEATMAP_COLLECTOR_MAX_DIRECT_MIB,
        HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE,
    ),
    FotMobLane.DAILY: (24_000, 1_536, 60),
    FotMobLane.REFRESH: (27_000, 1_536, 60),
    FotMobLane.BACKFILL: (20_000, 1_024, 45),
}


def _background_deadline(now: datetime) -> datetime:
    return datetime.combine(now.date(), BACKGROUND_DEADLINE, tzinfo=UTC)


def _daily_deadline(now: datetime) -> datetime:
    return datetime.combine(now.date(), DAILY_DEADLINE, tzinfo=UTC)


def build_child_conf(lane: FotMobLane, now_utc: datetime) -> dict[str, Any]:
    """Build the dynamic-contract child profile with admitted traffic caps."""

    normalized_lane = FotMobLane(lane)
    now = _as_utc(now_utc)
    if normalized_lane is FotMobLane.TRANSFERS and not (
        TRANSFER_WINDOW_START <= now.time().replace(tzinfo=None) < TRANSFER_HOLD_START
    ):
        raise ValueError("FotMob transfers child cannot start outside its runway")
    if normalized_lane is FotMobLane.PLAYERS and not (
        DAILY_WINDOW_START <= now.time().replace(tzinfo=None) < PLAYERS_HOLD_START
    ):
        raise ValueError("FotMob players child cannot start outside its runway")
    if normalized_lane is FotMobLane.HEATMAPS and not (
        DAILY_WINDOW_START <= now.time().replace(tzinfo=None) < HEATMAPS_HOLD_START
    ):
        raise ValueError("FotMob heatmaps child cannot start outside its runway")
    if (
        normalized_lane in BACKGROUND_LANES
        and now.time().replace(tzinfo=None) >= BACKGROUND_HOLD_START
    ):
        raise ValueError(
            "FotMob background child cannot start at or after the "
            f"{BACKGROUND_HOLD_START.strftime('%H:%M')} UTC cutoff"
        )
    max_requests, max_direct_mib, rpm = _LANE_CAPS[normalized_lane]
    catalog_contract = FOTMOB_CATALOG_CONTRACT_SCHEMA
    player_limit = 0
    match_limit = 0
    if normalized_lane is FotMobLane.TRANSFERS:
        deadline = datetime.combine(now.date(), TRANSFER_DEADLINE, tzinfo=UTC)
        entities = ("transfers",)
    elif normalized_lane is FotMobLane.PLAYERS:
        deadline = datetime.combine(now.date(), PLAYERS_DEADLINE, tzinfo=UTC)
        entities = PLAYER_COLLECTOR_ENTITIES
        catalog_contract = ""
        player_limit = PLAYER_COLLECTOR_PLAYER_LIMIT
    elif normalized_lane is FotMobLane.HEATMAPS:
        deadline = datetime.combine(now.date(), HEATMAPS_DEADLINE, tzinfo=UTC)
        entities = HEATMAP_COLLECTOR_ENTITIES
        catalog_contract = ""
        match_limit = HEATMAP_COLLECTOR_MATCH_LIMIT
    else:
        deadline = (
            _daily_deadline(now)
            if normalized_lane is FotMobLane.DAILY
            else _background_deadline(now)
        )
        # Карточки собирает отдельная полоса; актуальные полосы также
        # не расходуют матчевый бюджет на повтор трансферов.
        entities = tuple(
            entity for entity in FOTMOB_DAILY_ENTITIES
            if normalized_lane is FotMobLane.BACKFILL or entity != "transfers"
        )
    return {
        "mode": normalized_lane.value,
        "scope": "",
        "catalog_contract": catalog_contract,
        "entities": ",".join(entities),
        "max_requests": max_requests,
        "max_direct_mib": max_direct_mib,
        "max_proxy_mib": 0,
        "competition_limit": 0,
        "season_limit": 0,
        "match_limit": match_limit,
        "player_limit": player_limit,
        "requests_per_minute": rpm,
        "deadline": deadline.isoformat(),
    }


__all__ = [
    "FotMobLane",
    "FotMobSchedulerState",
    "LaneDecision",
    "advance_after_success",
    "build_child_conf",
    "choose_lane",
]
