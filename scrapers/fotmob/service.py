"""Application service for source-native FotMob ingestion.

The service coordinates four deliberately separate layers:

``transport -> raw object -> pure parser -> manifest-backed repository``.

It never derives a season from a calendar year, never uses a competition name
as identity, and never labels seasonless team/player/transfer snapshots as
historical.  Network work is bounded by an explicit ledger and all fan-out is
deduplicated before requests are scheduled.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta, timezone
import weakref
from typing import Any, Iterable, Iterator, Mapping, Optional, Sequence

from scrapers.fotmob.wave_memory import WaveMap, WaveProfiles, WaveStore

from .catalog import (
    CLASSIFIER_VERSION,
    SEASONS_PARSER_VERSION,
    CalendarMissingError,
    CatalogDiscovery,
    CatalogShapeError,
    SelectedSeasonMismatch,
    classify_competition,
    competition_from_league_payload,
    discover_competitions,
    parse_seasons,
    validate_selected_season,
)
from .domain import (
    CompetitionRef,
    CompetitionScopeEvidence,
    ProbeStatus,
    ScopeClassification,
    ScopeDecision,
    ScopeRef,
    SeasonBundle,
    SeasonRef,
)
from .field_map import INTENTIONAL_EXCLUSIONS, classify_paths
from .parsers import (
    _parse_standings,
    inventory_json_paths,
    parse_leaderboards,
    parse_season_bundle,
    parse_transfers,
)
from .planner import (
    BudgetExceeded,
    BudgetLedger,
    RunMode,
    SOURCE_GAP_REVIEW_AFTER,
    TransportBudget,
    tombstones_after_two_absences,
    utc_run_id,
)
from .repository import (
    DISCOVERY_INVENTORY_SCOPES,
    PARSER_VERSION,
    stable_json,
    SCOPE_OBSERVATIONS_TABLE,
    ManifestStatus,
    TableRows,
    TargetCommit,
    deterministic_target_batch_id,
    utc_now,
)
from .raw_store import RawStoreError
from .match_refresh import (
    LATE_MATCH_CUTOFF, MATCH_SETTLE_MARGIN,
    MatchRefresh, match_refresh, match_time, source_observed_at,
)
from .heatmaps import aggregate_heatmap_report
from .heatmap_service import (
    backfill_match_heatmaps as _backfill_match_heatmaps,
    sync_match_heatmap as _sync_match_heatmap,
)
from .transport import FetchOutcome, FetchResult, FotMobTransport, canonicalize_target


LOGGER = logging.getLogger(__name__)


# A dropped catalog/query connection is not FotMob changing its payload. Both
# used to land in the same ``except Exception`` and be committed as
# ``schema_drift``, which poisons the canary's drift signal and stops the
# backfill driver for an infrastructure hiccup (observed 2026-07-14: a Trino
# restart marked a player target as drift with an empty unknown-path list).
_INFRA_EXCEPTION_MODULES = frozenset(
    {
        "trino",
        "requests",
        "urllib3",
        "botocore",
        "boto3",
        "http",
        "socket",
        "ssl",
        "sqlalchemy",
    }
)
_INFRA_EXCEPTION_BASE_NAMES = frozenset(
    {
        "TrinoError",
        "RESTError",
        "CommitFailedException",
        "CommitStateUnknownException",
        "WaitingForLockException",
    }
)


def _failure_status(exc: BaseException) -> ManifestStatus:
    """Drift means the source changed shape; infrastructure faults retry."""

    # Writer-lock contention or lease loss is never a target parse/drift outcome;
    # let it unwind straight to the outer wave runner without a second commit.
    if any(base.__name__ == "WriterLockBusy" for base in type(exc).__mro__):
        raise exc
    if isinstance(exc, OSError):
        return ManifestStatus.RETRYABLE_FAILURE
    root_module = type(exc).__module__.split(".", 1)[0]
    if root_module in _INFRA_EXCEPTION_MODULES:
        return ManifestStatus.RETRYABLE_FAILURE
    # Name matched against the whole MRO (not just the leaf class), so
    # subclasses of TrinoError or PyIceberg catalog/commit errors still classify
    # as infrastructure without masking ArrowInvalid/ValidationError drift.
    if any(
        base.__name__ in _INFRA_EXCEPTION_BASE_NAMES
        for base in type(exc).__mro__
    ):
        return ManifestStatus.RETRYABLE_FAILURE
    return ManifestStatus.SCHEMA_DRIFT


def _is_stats_links_only(payload: Mapping[str, Any], overview: Mapping[str, Any]) -> bool:
    """The retained stats tab for 221=2020 holds links, not statistic rows."""
    stats = payload.get("stats")
    if not isinstance(stats, Mapping) or set(stats) != {
        "players", "teams", "seasonStatLinks", "seasonsWithLinks",
    }:
        return False
    links = stats["seasonStatLinks"]
    if not isinstance(links, list) or not links:
        return False
    link_types = {
        "Name": str, "CountryCode": str, "RelativePath": str, "League": str,
        "StageId": int, "TemplateId": int, "TournamentId": int,
    }
    for link in links:
        if not isinstance(link, Mapping) or link.keys() != link_types.keys():
            return False
        if any(type(link[key]) is not kind for key, kind in link_types.items()):
            return False
        if not link["Name"] or not link["RelativePath"]:
            return False
    previews = overview.get("topPlayers")
    if not isinstance(previews, Mapping) or set(previews) != {"byRating", "byGoals", "byAssists", "seeAllUrl"}:
        return False
    for section in ("byRating", "byGoals", "byAssists"):
        preview = previews[section]
        if not isinstance(preview, Mapping) or set(preview) != {"seeAllLink"}:
            return False
        if not isinstance(preview["seeAllLink"], str) or not preview["seeAllLink"]:
            return False
    return (
        stats["players"] is None and stats["teams"] is None
        and stats["seasonsWithLinks"] == [link["Name"] for link in links]
        and set(overview) == {
            "season", "selectedSeason", "table", "topPlayers", "hasTotw", "hasOngoingMatch", "shotMap", "matches",
        }
        and overview["table"] is None and overview["shotMap"] is None
        and overview["hasTotw"] is False and overview["hasOngoingMatch"] is False
        and previews["seeAllUrl"] == "stats"
        and payload.get("transfers") is None and payload.get("seasons") == []
    )


_CALENDAR_STUB_OPTIONAL_BOOL_KEYS = frozenset({"hasNationalTeams"})


def _is_unavailable_fixtures_stub(block: Any) -> bool:
    """Validate the metadata-only fixtures/overview.matches block of a stub."""
    if not isinstance(block, Mapping):
        return False
    if "hasOngoingMatch" not in block or block["hasOngoingMatch"] is not False:
        return False
    extra = set(block) - {"hasOngoingMatch"}
    if not extra <= _CALENDAR_STUB_OPTIONAL_BOOL_KEYS:
        return False
    return all(isinstance(block[key], bool) for key in extra)


def _is_table_only_calendar_stub(
    payload: Mapping[str, Any], overview: Mapping[str, Any]
) -> bool:
    """Historical season page with standings table but no match calendar (e.g. 273=2013 - Apertura)."""
    if (
        payload.get("stats") != {}
        or payload.get("transfers") is not None
        or payload.get("playoff") is not None
        or payload.get("matches") is not None
        or overview.get("leagueOverviewMatches") is not None
    ):
        return False
    qa_data = payload.get("QAData")
    if qa_data is not None and not isinstance(qa_data, list):
        return False
    if qa_data:
        return False
    allowed_overview = {
        "season",
        "selectedSeason",
        "table",
        "topPlayers",
        "hasTotw",
        "hasOngoingMatch",
        "shotMap",
        "matches",
        "leagueOverviewMatches",
    }
    if not set(overview) <= allowed_overview:
        return False
    if (
        overview.get("shotMap") is not None
        or overview.get("hasOngoingMatch") is not False
        or overview.get("hasTotw") is not False
    ):
        return False
    previews = overview.get("topPlayers")
    if previews is not None:
        if not isinstance(previews, Mapping):
            return False
        for key, value in previews.items():
            if key == "seeAllUrl":
                if not isinstance(value, str):
                    return False
                continue
            if (
                not isinstance(value, Mapping)
                or set(value) != {"seeAllLink"}
                or not isinstance(value["seeAllLink"], str)
                or not value["seeAllLink"]
            ):
                return False
    table = payload.get("table")
    overview_table = overview.get("table")
    if (
        not isinstance(table, list)
        or not table
        or not isinstance(overview_table, list)
        or not overview_table
    ):
        return False
    try:
        details = payload.get("details") if isinstance(payload.get("details"), Mapping) else {}
        comp_id = details.get("id")
        season_key = details.get("selectedSeason") or overview.get("selectedSeason")
        probe_scope = ScopeRef(
            int(comp_id) if isinstance(comp_id, int) and comp_id > 0 else 1,
            str(season_key) if season_key else "__probe__",
        )
        standings, _, issues = _parse_standings(payload, probe_scope)
    except Exception:
        return False
    if not standings:
        return False
    return not any(issue.code in _BLOCKING_PARSE_ISSUES for issue in issues)


def _is_calendar_unavailable_stub(payload: Mapping[str, Any]) -> bool:
    """Recognize the retained metadata-only source page, never an empty list.

    This shape was observed for six included competitions before #1288 and
    with only a seasons tab (#1812), an index of stats links (221=2020), or
    historical standings without fixtures (273=2013 - Apertura).
    From 2026-12-08 FotMob also sends a boolean ``hasNationalTeams`` flag inside
    ``fixtures`` and ``overview.matches`` on those metadata-only stubs.
    Extra calendar fields and malformed explicit lists remain schema drift.
    Caller must still validate all JSON paths and protect committed matches.
    """
    overview = payload.get("overview")
    fixtures = payload.get("fixtures")
    overview_matches = overview.get("matches") if isinstance(overview, Mapping) else None
    if not (
        isinstance(overview, Mapping)
        and _is_unavailable_fixtures_stub(fixtures)
        and _is_unavailable_fixtures_stub(overview_matches)
        and payload.get("playoff") is None
    ):
        return False
    tabs = payload.get("tabs")
    if (
        "matches" not in payload
        and "leagueOverviewMatches" not in overview
        and payload.get("table") is None
        and (
            (tabs in ([], ["seasons"]) and payload.get("stats") == {})
            or (tabs == ["stats"] and _is_stats_links_only(payload, overview))
        )
    ):
        return True
    return (
        tabs == ["overview", "table", "seasons"]
        and _is_table_only_calendar_stub(payload, overview)
    )


MATCH_CONTENT_SECTIONS = (
    "matchFacts",
    "stats",
    "playerStats",
    "lineup",
    "shotmap",
    "h2h",
    "momentum",
)


def _section_content_available(value: Any) -> bool:
    """Explicit availability cases for one match-content section value.

    The source answers with JSON ``false`` when a section has no content
    (#2302: 436210 stored momentum observations were masked available on it),
    and public FotMob parsers read that ``false`` as an explicit no-section
    sentinel.  Availability therefore means usable content, not key presence:
    ``missing``/``null``/``false``/``empty`` containers are unavailable, a
    non-empty object/list (``valid``) is available, and any other scalar
    (``unexpected``) carries no section content either.  An unavailable
    section is a source omission, never a parse error.
    """

    if value is None or value is False:
        return False
    if isinstance(value, Mapping):
        return bool(value)
    if isinstance(value, (list, tuple)):
        return bool(value)
    return False


# The source's own ``hits`` counter for a transfer stream routinely overstates
# the number of events it actually serves by one or two (#1074: six
# competitions, every page fetched and parsed cleanly, zero duplicates, and
# still 1-2 events short of ``hits``). A deficit within this tolerance on a
# fully exhausted stream is the source disagreeing with itself, not missing
# collection work.
TRANSFER_SOURCE_HITS_TOLERANCE = 2
# Расхождение растёт вместе с потоком: 13.08 у турнира 86 (окно 1 год) источник
# отдал 15 страниц и ровно 677 строк без единого дубля, а в ``hits`` заявил 681.
# Собирать было нечего — не хватало самому счётчику, — но абсолютный допуск в два
# события красил ран целиком. Поэтому допуск ещё и долевой.
TRANSFER_SOURCE_HITS_TOLERANCE_RATIO = 0.01

# Older batches dropped overlaps with earlier pages: their physical rows were
# not a function of this page's raw bytes. Keep those published batches intact.
TRANSFER_PAGE_ROW_POLICY = "transfer-page-snapshot-v1"

_BLOCKING_PARSE_ISSUES = frozenset(
    {
        "invalid_match",
        "match_without_id",
        "playoff_match_without_id",
        "invalid_standing",
        "invalid_playoff_matchup",
    }
)


def _aware_datetime(value: Optional[str | datetime]) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def _validated_at(previous: Optional[Mapping[str, Any]]) -> Optional[datetime]:
    """Момент, когда цель в последний раз подтвердил сам источник.

    Реплей сырья из raw store (``STALE_REPLAY`` после 5xx) коммитится как
    ``success`` со свежим ``completed_at``, но сеть при этом ничего не
    подтверждала. Порог свежести обязан такую запись игнорировать, иначе
    недоступность источника замораживает цель на весь TTL (а матч, у которого
    TTL бесконечен, — навсегда)."""

    if not previous or previous.get("stale"):
        return None
    capabilities = previous.get("capabilities_json") or {}
    if isinstance(capabilities, str):
        capabilities = json.loads(capabilities)
    return _aware_datetime(
        capabilities.get("validated_at") or capabilities.get("source_observed_at")
        or previous.get("fetched_at")
    )


def _content_hash(values: Iterable[str]) -> str:
    material = "\0".join(sorted(str(value) for value in values)).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _completion_target_key(
    target_type: str,
    competition_id: int,
    source_season_key: Optional[str],
    plan_signature: str,
) -> str:
    """Hash a logical completion identity without normalizing source season."""

    material = _json(
        {
            "competition_id": int(competition_id),
            "plan_signature": str(plan_signature),
            "source_season_key": source_season_key,
            "target_type": str(target_type),
        }
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _json(value: Any) -> str:
    return stable_json(value)


def _validate_response_id(kind: str, requested: Any, received: Any) -> None:
    """Reject an unidentifiable or misrouted response before publishing rows."""

    source_id = received
    if isinstance(source_id, str) and re.fullmatch(r"[0-9]+", source_id):
        source_id = int(source_id)
    if type(source_id) is not int or source_id <= 0 or source_id != int(requested):
        raise CatalogShapeError(
            f"{kind} response id mismatch: requested {requested}, received {received!r}"
        )


_PROFILE_BACKOFF = (
    timedelta(minutes=15),
    timedelta(hours=1),
    timedelta(hours=6),
    timedelta(hours=24),
)
_PROFILE_REVIEW_INTERVAL = timedelta(days=30)
# Порог свежести таблиц лидеров (A6/#1198). Исходно (#1146) стоял 24 часа: замер
# 15–18.08 показал, что в пределах 48 часов content_hash не менялся ни у одного из
# 398 повторов, и 24 часа взяли с запасом вдвое.
#
# Почему 24 часа оказались декоративными (урок 74): период полосы контура тоже
# 24 часа, поэтому порог, равный периоду, не отсекает почти ничего. Замер 20.08
# по манифесту за 7 суток это подтверждает: leaderboard — самая крупная статья
# бюджета (28,2 % физических сетевых вызовов, 25 368 обращений), из них 47,0 %
# возвращают 304, а медиана фактического цикла повтора — 57,7 часа. То есть порог
# 24 часа стоит вдвое ниже того интервала, с которым цель реально ходит.
#
# Почему 72, а не 120: 72 часа впервые перекрывают реальную медиану 57,7 ч и
# начинают отсекать повторы, оставаясь в пределах наблюдаемого поведения. Для 120
# часов данных нет — замер #1146 фиксирует неизменность только до 48 часов, а
# дальше содержимое у части целей уже менялось; пять суток задержки увеличили бы
# устарелость без основания.
#
# Экономию НЕ выводить из доли 28,2 %: распределение возрастов внутри интервала
# 57–72 ч неизвестно, а 304 не тождественен «ничего не изменилось» у каждого
# ответа 200. Перемерить по закрытой волне после доставки.
LEADERBOARD_REFRESH_AFTER = timedelta(hours=72)
# Порог свежести карточки команды (A6/#1198). Раньше стоял безымянным литералом
# timedelta(hours=20) прямо в сигнатуре sync_team_snapshots — то есть был короче
# периода полосы (24 ч) и по уроку 74 почти ничего не отсекал.
#
# Замер 20.08 по снимкам за 14 суток, что мы теряем при удлинении порога:
#
#   интервал      повторов   изменился паспорт   изменился состав
#   < 24 ч          3054       33 (1,1 %)          442 (18,0 %)
#   24–48 ч         6661        9 (0,14 %)         936 (19,5 %)
#   48–72 ч         4790        9 (0,19 %)         566 (22,9 %)
#   > 72 ч          1852       13 (0,7 %)          387 (38,7 %)
#
# Паспорт (название, страна, стадион, вместимость) не меняется практически
# никогда, поэтому за него порог не платит. Платит он составом: тот меняется у
# 19,5 % команд на интервале 24–48 ч, а состав — единственный источник НОВЫХ
# игроков (см. ниже current_squad_player_ids). Цена 48 часов — узнать о переходе
# позже на срок до двух суток; данные при этом не теряются, только отстают.
#
# Почему это приемлемо: команда — 26,7 % физических сетевых обращений платформы,
# вторая статья бюджета после таблиц лидеров, а на сами матчи уходит 2,8 %.
# Освобождённые слоты уходят матчам, ради чего порог и поднимается.
#
# ⚠️ Замер сделан в августе, при ОТКРЫТОМ трансферном окне — это верхняя оценка
# изменчивости состава, а не годовая норма. Перемерить в сентябре.
#
# Важно: пропуск свежей команды НЕ останавливает поиск игроков — в ветке пропуска
# состав берётся из БД (current_squad_player_ids), поэтому уже известные игроки
# продолжают попадать в план как прежде.
TEAM_REFRESH_AFTER = timedelta(hours=48)
# Политика карточки игрока (#1196, решение владельца 20.08): один сетевой сбор
# на подтверждённую identity, без регулярных обновлений. Карточка нужна прежде
# всего ради паспортного поля foot; состав уже несёт рост и дату рождения, а
# каноническую историю рыночной стоимости ведёт Transfermarkt.
#
# Это не «бесконечный timedelta»: None включает явный предикат присутствия.
# Новый игрок собирается сразу; stale replay, REPLAY и force_refresh остаются
# штатными обходами. Возраст и покрытие карточек контролирует Silver DQ.
PLAYER_CARD_POLICY = "once_per_identity"
PLAYER_REFRESH_AFTER: Optional[timedelta] = None


def profile_probe_delay(
    attempt_count: int,
    competition_id: int,
    retry_after: Optional[timedelta] = None,
) -> timedelta:
    """Return the bounded profile retry ladder with stable per-id jitter."""

    if retry_after is not None:
        if retry_after < timedelta(0):
            raise ValueError("retry_after must not be negative")
        return retry_after
    if int(attempt_count) < 1:
        raise ValueError("attempt_count must be positive")
    base = _PROFILE_BACKOFF[min(int(attempt_count), len(_PROFILE_BACKOFF)) - 1]
    digest = hashlib.sha256(
        f"{int(competition_id)}:{int(attempt_count)}".encode("ascii")
    ).digest()
    return base + timedelta(seconds=int.from_bytes(digest[:2], "big") % 60)


def _catalog_fingerprint(
    competition: CompetitionRef,
    conflict_variants: Sequence[CompetitionRef] = (),
) -> str:
    values = asdict(competition)
    values.pop("source_paths", None)
    normalized_variants: set[str] = set()
    for variant in conflict_variants:
        variant_values = asdict(variant)
        variant_values.pop("source_paths", None)
        normalized_variants.add(_json(variant_values))
    values["conflict_variants"] = [
        json.loads(rendered) for rendered in sorted(normalized_variants)
    ]
    return hashlib.sha256(_json(values).encode("utf-8")).hexdigest()


def _profile_ref_from_evidence(
    catalog: CompetitionRef, evidence: CompetitionScopeEvidence
) -> CompetitionRef:
    if evidence.profile_name is None:
        return catalog
    return replace(
        catalog,
        name=evidence.profile_name,
        gender=evidence.source_gender,
        age_group=evidence.source_age_group,
        competition_type=evidence.source_type,
        source_paths=("$.details",),
    )


def _classification_from_evidence(
    catalog: CompetitionRef, evidence: CompetitionScopeEvidence
) -> ScopeClassification:
    return ScopeClassification(
        _profile_ref_from_evidence(catalog, evidence),
        evidence.decision,
        evidence.reason,
        evidence.policy_rule,
    )


def _profile_probe_due(
    evidence: Optional[CompetitionScopeEvidence],
    *,
    catalog_fingerprint: str,
    observed_at: datetime,
) -> bool:
    if evidence is None:
        return True
    if (
        evidence.classifier_version != CLASSIFIER_VERSION
        or evidence.catalog_fingerprint != catalog_fingerprint
    ):
        return True
    if evidence.probe_status in {ProbeStatus.PENDING, ProbeStatus.NOT_FOUND}:
        return evidence.next_probe_at is None or evidence.next_probe_at <= observed_at
    if evidence.decision in {
        ScopeDecision.EXCLUDED,
        ScopeDecision.REVIEW_REQUIRED,
    }:
        due = evidence.next_probe_at or (
            evidence.observed_at + _PROFILE_REVIEW_INTERVAL
        )
        return due <= observed_at
    return False


def _next_profile_attempt(
    previous: Optional[CompetitionScopeEvidence],
    *,
    catalog_fingerprint: str,
) -> int:
    if (
        previous is None
        or previous.catalog_fingerprint != catalog_fingerprint
        or previous.classifier_version != CLASSIFIER_VERSION
        or previous.probe_status not in {ProbeStatus.PENDING, ProbeStatus.NOT_FOUND}
    ):
        return 1
    if previous.probe_attempt_count is not None:
        return min(max(0, previous.probe_attempt_count) + 1, len(_PROFILE_BACKOFF))
    if previous.next_probe_at is None:
        return 1
    legacy_delay = previous.next_probe_at - previous.observed_at
    for index, base in enumerate(_PROFILE_BACKOFF):
        if base <= legacy_delay < base + timedelta(minutes=1):
            return min(index + 2, len(_PROFILE_BACKOFF))
    return 1


def _event_year(value: Any, fallback: int) -> int:
    match = re.search(r"(?:19|20)\d{2}", str(value or ""))
    return int(match.group(0)) if match else fallback


def _is_source_missing_match_payload(data: Any, requested_match_id: str | int) -> bool:
    """FotMob answers HTTP 200 with this exact error body when a match has no
    stored details (deep history, abandoned fixtures). Anything looser — extra
    keys, another message — must keep falling through to schema drift."""

    return (
        isinstance(data, Mapping)
        and data.get("error") is True
        and str(data.get("message", "")).strip().lower() == "data not found"
        and "matchId" in data
        and str(data.get("matchId")) == str(requested_match_id)
        and set(data) <= {"error", "matchId", "message"}
    )


def _is_source_missing_player(data: Any) -> bool:
    """FotMob serves a well-formed Next.js payload whose ``pageProps.data`` is
    ``null`` for players with no stored profile (deep-history / delisted players).
    The legacy scraper skips these; the native path must treat them as an
    intentional absence, not schema drift. Fail closed: only an explicit
    ``data is None`` inside a real pageProps container counts — a payload missing
    that container is malformed and stays a hard parse failure."""

    if not isinstance(data, Mapping):
        return False
    props = data.get("props")
    containers = (
        data.get("pageProps"),
        props.get("pageProps") if isinstance(props, Mapping) else None,
    )
    return any(
        isinstance(container, Mapping)
        and "data" in container
        and container.get("data") is None
        for container in containers
    )


def _is_not_found_stub(data: Any) -> bool:
    """FotMob answers HTTP 200 with a bare routing stub for a team it has no
    page for — an unfilled future bracket advertises ``team_id`` 0 and gets one
    every run. Fail closed: only the stub on its own counts, so a payload that
    carries a team alongside it keeps falling through to schema drift."""

    action = data.get("action") if isinstance(data, Mapping) else None
    return (
        isinstance(data, Mapping)
        and set(data) == {"action"}
        and isinstance(action, Mapping)
        and "notFound" in action
    )


def _fetch_manifest_status(fetch: FetchResult) -> ManifestStatus:
    if fetch.outcome in {FetchOutcome.SUCCESS, FetchOutcome.STALE_REPLAY}:
        return ManifestStatus.SUCCESS
    if fetch.outcome == FetchOutcome.NOT_MODIFIED:
        return ManifestStatus.NOT_MODIFIED
    if fetch.outcome == FetchOutcome.NOT_AVAILABLE:
        # HTTP 204/404 (and a generic JSON null body) proves only that this URL
        # did not yield content. It cannot tombstone an advertised source
        # entity. Entity parsers opt into NOT_AVAILABLE only with scoped proof.
        return ManifestStatus.TERMINAL_FAILURE
    if fetch.outcome == FetchOutcome.RETRYABLE_FAILURE:
        return ManifestStatus.RETRYABLE_FAILURE
    return ManifestStatus.TERMINAL_FAILURE


@dataclass
class OperationResult:
    entity: str
    attempted: int = 0
    succeeded: int = 0
    skipped: int = 0
    not_available: int = 0
    review_required: int = 0
    tables: list[str] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    retryable: list[str] = field(default_factory=list)
    terminal: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    def record_exception(self, message: str, exc: BaseException) -> None:
        """Keep the manifest failure classification through scope scheduling."""
        if _failure_status(exc) == ManifestStatus.RETRYABLE_FAILURE:
            self.retryable.append(message)
            self.metadata["infrastructure_failures"] = (
                self.metadata.get("infrastructure_failures", 0) + 1
            )
        else:
            self.errors.append(message)

    @property
    def ok(self) -> bool:
        return not self.errors and not self.retryable and not self.terminal

    @property
    def status(self) -> str:
        if self.errors or self.terminal:
            return "failed"
        if self.retryable:
            return "retryable"
        if self.review_required:
            return "review_required"
        return "success"

    def as_dict(self) -> dict[str, Any]:
        return {
            "entity": self.entity,
            "status": self.status,
            "attempted": self.attempted,
            "succeeded": self.succeeded,
            "skipped": self.skipped,
            "not_available": self.not_available,
            "review_required": self.review_required,
            "tables": list(dict.fromkeys(self.tables)),
            "counts": dict(self.counts),
            "errors": list(self.errors),
            "retryable": list(self.retryable),
            "terminal": list(self.terminal),
            "metadata": dict(self.metadata),
        }


@dataclass
class CatalogResult:
    operation: OperationResult
    discovery: Optional[CatalogDiscovery] = None
    classifications: tuple[ScopeClassification, ...] = ()
    fetch: Optional[FetchResult] = None
    profile_payloads: Mapping[int, Mapping[str, Any]] = field(default_factory=dict)
    evidence: Mapping[int, CompetitionScopeEvidence] = field(default_factory=dict)


@dataclass
class CompetitionDiscoveryResult:
    competition: CompetitionRef
    classification: ScopeClassification
    operation: OperationResult
    seasons: tuple[SeasonRef, ...] = ()
    selected_bundle: Optional[SeasonBundle] = None
    fetch: Optional[FetchResult] = None


@dataclass
class RunReport:
    run_id: str
    mode: str
    started_at: datetime
    completed_at: Optional[datetime] = None
    operations: list[OperationResult] = field(default_factory=list)
    budget: dict[str, int] = field(default_factory=dict)
    transport: dict[str, Any] = field(default_factory=dict)
    stop_reason: Optional[str] = None
    blocked_until: Optional[datetime] = None
    exclusions: tuple[dict[str, str], ...] = INTENTIONAL_EXCLUSIONS

    @property
    def ok(self) -> bool:
        return self.stop_reason != "ban" and bool(self.operations) and all(item.ok for item in self.operations)

    @property
    def status(self) -> str:
        return "success" if self.ok else "incomplete"

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "mode": self.mode,
            "status": self.status,
            "stop_reason": self.stop_reason,
            "blocked_until": self.blocked_until.isoformat() if self.blocked_until else None,
            "started_at": self.started_at.isoformat(),
            "completed_at": self.completed_at.isoformat()
            if self.completed_at
            else None,
            "operations": [item.as_dict() for item in self.operations],
            "budget": dict(self.budget),
            "transport": dict(self.transport),
            "intentional_exclusions": list(self.exclusions),
        }


class FotMobIngestService:
    """Coordinate bounded discovery, parsing and canonical persistence."""

    def __init__(
        self,
        *,
        transport: FotMobTransport,
        repository: Any,
        mode: RunMode = RunMode.DAILY,
        budget: Optional[TransportBudget] = None,
        run_id: Optional[str] = None,
        max_workers: int = 4,
        preload_target_types: Optional[Iterable[str]] = None,
        field_inventory_sample_rate: float = 1.0,
        strict_unknown_paths: bool = True,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be at least one")
        sample_rate = float(field_inventory_sample_rate)
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError("field_inventory_sample_rate must be between 0.0 and 1.0")
        self.transport = transport
        self.repository = repository
        self.mode = RunMode(mode)
        self.run_id = run_id or utc_run_id()
        self.ledger = BudgetLedger(budget or TransportBudget())
        self.max_workers = min(int(max_workers), 16)
        self.field_inventory_sample_rate = sample_rate
        self.strict_unknown_paths = bool(strict_unknown_paths)
        self._late_match_requests = 0
        self._late_heatmap_requests = 0
        self._heatmap_budget_error = None
        self._budget_lock = threading.Lock()
        self._cancelled = threading.Event()
        self._next_build_id: Optional[str] = None
        self._catalog_profile_fetches: dict[int, FetchResult] = {}
        self._catalog_refs: dict[int, CompetitionRef] = {}
        self._catalog_fingerprints: dict[int, str] = {}
        self._catalog_conflict_fields: dict[int, tuple[str, ...]] = {}
        self._catalog_evidence: dict[int, CompetitionScopeEvidence] = {}
        self.repository.ensure_schema()
        # One query up front replaces one per target: incremental planning asks
        # the manifest about every single target it considers.
        preload = getattr(self.repository, "preload_manifest_index", None)
        if preload is not None:
            # Свежесть цели помнится глобально, а не в границах рана: backfill
            # больше не перекачивает то, что собрал предыдущий ран (#1146).
            if preload_target_types is not None:
                try:
                    preload(target_types=preload_target_types)
                except TypeError:
                    preload()
            else:
                preload()

    def cancel(self) -> None:
        """Cooperatively stop scheduling/retrying worker requests."""

        self._cancelled.set()
        cancel_transport = getattr(self.transport, "cancel", None)
        if cancel_transport is not None:
            cancel_transport()

    def close(self) -> None:
        """Release HTTP transport and repository Trino resources."""
        close_transport = getattr(self.transport, "close", None)
        if callable(close_transport):
            close_transport()
        close_repository = getattr(self.repository, "close", None)
        if callable(close_repository):
            close_repository()
            return
        writer = getattr(self.repository, "writer", None)
        close_writer = getattr(writer, "close", None)
        if callable(close_writer):
            close_writer()
            return
        manager = getattr(writer, "_trino_manager", None)
        if manager is not None:
            writer._trino_manager = None
            close_manager = getattr(manager, "close", None)
            if callable(close_manager):
                close_manager()

    def __enter__(self) -> "FotMobIngestService":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close()
        return False

    def _raise_if_cancelled(self) -> None:
        if self._cancelled.is_set():
            raise RuntimeError("FotMob ingestion cancelled")
        deadline = getattr(self, "deadline_at", None)
        if deadline is not None and utc_now() >= deadline:
            raise RuntimeError("FotMob ingestion deadline reached")

    def _account(self, fetch: FetchResult) -> None:
        with self._budget_lock:
            self.ledger.account_fetch(
                attempts=fetch.attempts,
                direct_bytes=fetch.direct_bytes,
                proxy_bytes=fetch.proxy_bytes,
            )

    def _fetch(
        self,
        endpoint: str,
        params: Optional[Mapping[str, Any]] = None,
        *,
        replay: bool = False,
    ) -> FetchResult:
        self._raise_if_cancelled()
        if replay or self.mode == RunMode.REPLAY:
            target = canonicalize_target(endpoint, params)
            previous = self.repository.latest_success(target.target_key)
            fetch = (
                self.transport.replay_target_key(target.target_key, observation=previous)
                if previous is not None else self.transport.replay_json(endpoint, params)
            )
            self._account(fetch)
            self._raise_if_cancelled()
            return fetch
        with self._budget_lock:
            max_attempts = max(1, int(getattr(self.transport, "max_attempts", 1)))
            if self.ledger.remaining_requests < max_attempts:
                raise BudgetExceeded(
                    "remaining request budget cannot cover one retry-bounded "
                    f"target ({self.ledger.remaining_requests}<{max_attempts})"
                )
            if self.ledger.direct_bytes >= self.ledger.budget.max_direct_bytes:
                raise BudgetExceeded("FotMob direct-byte budget exhausted")
        attempt_stats = getattr(self.transport, "thread_attempt_stats", None)
        if attempt_stats is not None:
            attempt_stats(reset=True)
        try:
            fetch = self.transport.fetch_json(endpoint, params)
        except Exception:
            if attempt_stats is not None:
                with self._budget_lock:
                    self.ledger.account_fetch(**attempt_stats())
            raise
        self._account(fetch)
        self._raise_if_cancelled()
        return fetch

    def _fetch_many(
        self,
        requests: Sequence[tuple[str, str, Optional[Mapping[str, Any]]]],
        *,
        replay: bool = False,
        wave_store: Optional[WaveStore] = None,
    ) -> dict[str, FetchResult | Exception] | WaveMap:
        """Fetch unique targets concurrently while preserving caller keys.

        With ``wave_store`` the result is a :class:`WaveMap`: every completed
        ``FetchResult`` is spooled to the store as soon as it finishes and
        only ``max_workers`` fetches are in flight per batch, while failures
        stay in memory as the original exception values.
        """

        unique: dict[str, tuple[str, Optional[Mapping[str, Any]]]] = {}
        for key, endpoint, params in requests:
            unique.setdefault(key, (endpoint, params))
        if not unique:
            return WaveMap(wave_store) if wave_store is not None else {}
        self._raise_if_cancelled()
        # A single transport call may consume max_attempts.  Do not launch a
        # concurrent wave that could cross the hard request ceiling.
        max_attempts = max(1, int(getattr(self.transport, "max_attempts", 1)))
        output: dict[str, FetchResult | Exception] | WaveMap = (
            WaveMap(wave_store) if wave_store is not None else {}
        )
        if not replay and self.mode != RunMode.REPLAY:
            safe_count = self.ledger.remaining_requests // max_attempts
            if safe_count <= 0:
                raise BudgetExceeded(
                    "remaining request budget cannot cover one retry-bounded target"
                )
            items = list(unique.items())
            unique = dict(items[:safe_count])
            for key, _ in items[safe_count:]:
                output[key] = BudgetExceeded(
                    "target was not scheduled because the request budget "
                    "cannot cover its bounded retries"
                )
        if wave_store is None:
            with ThreadPoolExecutor(max_workers=min(self.max_workers, len(unique))) as pool:
                futures = {
                    pool.submit(self._fetch, endpoint, params, replay=replay): key
                    for key, (endpoint, params) in unique.items()
                }
                for future in as_completed(futures):
                    self._raise_if_cancelled()
                    if getattr(self.transport, "stop_reason", None) == "ban":
                        for pending in futures:
                            pending.cancel()
                    key = futures[future]
                    try:
                        output[key] = future.result()
                    except Exception as exc:  # result reports exact target failure
                        output[key] = exc
            return output
        # Bounded wave: submit groups of at most max_workers, spill each
        # completed fetch immediately, and never retain finished futures
        # from an old batch.  After a ban no new HTTP is started and every
        # unsubmitted key is reported as cancelled.
        items = list(unique.items())
        index = 0
        with ThreadPoolExecutor(max_workers=min(self.max_workers, len(items))) as pool:
            # A ban advertised before the first bounded batch must skip the
            # loop entirely so the existing cancellation results below cover
            # every not-yet-submitted target; legacy unbounded path untouched.
            banned = getattr(self.transport, "stop_reason", None) == "ban"
            while index < len(items) and not banned:
                batch = items[index:index + self.max_workers]
                index += len(batch)
                futures = {
                    pool.submit(self._fetch, endpoint, params, replay=replay): key
                    for key, (endpoint, params) in batch
                }
                for future in as_completed(futures):
                    self._raise_if_cancelled()
                    if getattr(self.transport, "stop_reason", None) == "ban":
                        banned = True
                        for pending in futures:
                            pending.cancel()
                    key = futures[future]
                    try:
                        value = future.result()
                    except Exception as exc:  # result reports exact target failure
                        output[key] = exc
                    else:
                        output[key] = value  # spool IO failures propagate
                # Finished futures are dropped with their batch here.
            for key, _ in items[index:]:
                output[key] = CancelledError(
                    "target was not submitted because the transport reported a ban"
                )
        return output

    def _replay_many_target_keys(
        self,
        targets: Mapping[str, Mapping[str, Any]],
    ) -> dict[str, FetchResult | Exception]:
        """Replay exact raw manifests concurrently without reconstructing URLs."""

        unique = {
            str(entity_id): observation for entity_id, observation in targets.items()
        }
        if not unique:
            return {}
        self._raise_if_cancelled()

        def replay(observation: Mapping[str, Any]) -> FetchResult:
            fetch = self.transport.replay_target_key(
                str(observation["target_key"]), observation=observation,
            )
            self._account(fetch)
            self._raise_if_cancelled()
            return fetch

        output: dict[str, FetchResult | Exception] = {}
        with ThreadPoolExecutor(max_workers=min(self.max_workers, len(unique))) as pool:
            futures = {
                pool.submit(replay, target_key): entity_id
                for entity_id, target_key in unique.items()
            }
            for future in as_completed(futures):
                self._raise_if_cancelled()
                entity_id = futures[future]
                try:
                    output[entity_id] = future.result()
                except Exception as exc:
                    output[entity_id] = exc
        return output

    def _commit_for_fetch(
        self,
        fetch: FetchResult,
        *,
        target_type: str,
        status: Optional[ManifestStatus] = None,
        competition_id: Optional[int] = None,
        source_season_key: Optional[str] = None,
        entity_id: Optional[str | int] = None,
        datasets: Sequence[TableRows] = (),
        expected_counts: Optional[Mapping[str, int]] = None,
        capabilities: Optional[Mapping[str, Any]] = None,
        exclusions: Sequence[Mapping[str, Any] | str] = (),
        unknown_paths: Sequence[str] = (),
        error_code: Optional[str] = None,
        error: Optional[str] = None,
        observation_id: Optional[str] = None,
        retry_after: Optional[datetime] = None,
        force_dataset_write: bool = False,
    ) -> list[str]:
        manifest_status = status or _fetch_manifest_status(fetch)
        capabilities = dict(capabilities or {})
        capabilities["canonical_url"] = fetch.url
        if fetch.validated_at or fetch.source_observed_at or fetch.fetched_at:
            capabilities["validated_at"] = fetch.validated_at or fetch.source_observed_at or fetch.fetched_at
        if not fetch.stale and manifest_status in {
            ManifestStatus.SUCCESS, ManifestStatus.NOT_MODIFIED, ManifestStatus.NOT_AVAILABLE,
        }:
            observed = match_time(fetch.source_observed_at or fetch.validated_at or fetch.fetched_at)
            if observed is not None:
                # League and season-catalog manifests are read as ISO timestamps
                # by the daily meter; keep an explicit UTC offset independent of
                # SQL session.
                capabilities["source_observed_at"] = (
                    observed.replace(tzinfo=timezone.utc) if target_type != "match"
                    else observed
                ).isoformat()
        commit = TargetCommit(
            run_id=self.run_id,
            target_type=target_type,
            target_key=fetch.target_key,
            status=manifest_status,
            competition_id=(
                str(competition_id) if competition_id is not None else None
            ),
            source_season_key=source_season_key,
            entity_id=(str(entity_id) if entity_id is not None else None),
            content_hash=fetch.content_hash,
            observation_id=(
                observation_id
                if observation_id is not None
                else (self.run_id if target_type == "all_leagues" else None)
            ),
            raw_uri=fetch.raw_uri,
            fetch_outcome=fetch.status,
            http_status=fetch.http_status,
            attempts=fetch.attempts,
            retries=fetch.retries,
            cache_hit=fetch.cache_hit,
            stale=fetch.stale,
            fetched_at=_aware_datetime(fetch.fetched_at),
            validated_at=_aware_datetime(fetch.validated_at or fetch.source_observed_at or fetch.fetched_at),
            retry_after=retry_after,
            direct_bytes=fetch.direct_bytes,
            proxy_bytes=fetch.proxy_bytes,
            encoded_bytes=fetch.encoded_bytes,
            decoded_bytes=fetch.decoded_bytes,
            expected_counts=expected_counts or {},
            capabilities=capabilities or {},
            exclusions=exclusions,
            unknown_paths=unknown_paths,
            error_code=error_code,
            error=error or fetch.error,
        )
        # A 304, raw replay, or byte-identical 200 may point at a batch that is
        # already logically committed.  Re-parsing remains useful to validate
        # current code and feed downstream fan-out, but appending the same
        # physical rows again only creates Iceberg files/metadata.  Reuse is
        # safe only after a successful manifest for the exact deterministic
        # batch; raw cache presence alone is insufficient after a crash.
        datasets_to_write = datasets
        if (
            datasets
            and target_type != "all_leagues"
            and manifest_status
            in {
                ManifestStatus.SUCCESS,
                ManifestStatus.NOT_MODIFIED,
            }
        ):
            # competition_profile and competition_seasons share the /leagues?id=
            # target_key, so profile revalidation would shadow competition_seasons
            # if checked by target_key alone.
            previous = (
                self.repository.latest_entity_success(target_type, entity_id)
                if target_type == "competition_seasons" and entity_id is not None
                else self.repository.latest_success(fetch.target_key)
            )
            if (
                not force_dataset_write
                and previous
                and previous.get("batch_id") == commit.batch_id
            ):
                datasets_to_write = ()
        return self.repository.commit(commit, datasets_to_write)

    @staticmethod
    def _record_failure(result: OperationResult, key: str, fetch: FetchResult) -> None:
        if fetch.outcome == FetchOutcome.NOT_AVAILABLE:
            # Транспортное 204/404 не хоронит сущность (tombstone ставит только
            # entity-aware парсер) — значит и неустранимым отказом операции оно
            # быть не может: те же цели отдаются со следующей попытки. Терминал
            # здесь красил весь ран и закрывал скоуп без права на повтор
            # (next_retry_at=None), теряя его до конца полосы.
            result.retryable.append(
                f"{key}: unscoped transport absence ({fetch.http_status})"
            )
        elif fetch.outcome == FetchOutcome.RETRYABLE_FAILURE:
            result.retryable.append(key)
        else:
            result.terminal.append(key)

    @staticmethod
    def _record_season_fetch_failure(result: OperationResult, fetch: FetchResult) -> None:
        # HTTP-статус отказа нужен планировщику скоупов (#2697): стойкая ошибка
        # источника по одному сезону отличает от остальных повторов.
        result.metadata["season_fetch"] = {
            "http_status": fetch.http_status,
            "outcome": fetch.status,
            "error": fetch.error,
        }
        FotMobIngestService._record_failure(result, fetch.url, fetch)

    def _should_collect_field_inventory(self, target_key: str) -> bool:
        if self.mode == RunMode.REPLAY or self.field_inventory_sample_rate >= 1.0:
            return True
        if self.field_inventory_sample_rate <= 0.0:
            return False
        bucket = int(
            hashlib.sha256(str(target_key).encode("utf-8")).hexdigest()[:8],
            16,
        )
        return bucket < int(self.field_inventory_sample_rate * 0x100000000)

    def _collect_inventory(
        self,
        target_type: str,
        payload: Any,
        *,
        target_key: str,
        precomputed_paths: Optional[Iterable[str]] = None,
        competition_id: Optional[int] = None,
        source_season_key: Optional[str] = None,
    ) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
        if not self._should_collect_field_inventory(target_key):
            return [], ()
        paths = (
            precomputed_paths
            if precomputed_paths is not None
            else inventory_json_paths(payload)
        )
        inventory, unknown = self._inventory_rows(
            target_type,
            paths,
            competition_id=competition_id,
            source_season_key=source_season_key,
        )
        if unknown and not self.strict_unknown_paths:
            LOGGER.warning(
                "FotMob additive/unclassified %s JSON paths (non-blocking): %s",
                target_type,
                list(unknown),
            )
            return inventory, ()
        return inventory, unknown

    def _can_fast_path_not_modified(
        self,
        fetch: FetchResult,
        *,
        target_type: str,
        force_dataset_write: bool = False,
    ) -> Optional[Mapping[str, Any]]:
        """Return prior manifest row when a 304 can skip re-parsing and dedup."""
        if (
            force_dataset_write
            or fetch.outcome != FetchOutcome.NOT_MODIFIED
            or not fetch.content_hash
        ):
            return None
        previous = self.repository.latest_success(fetch.target_key)
        if not isinstance(previous, Mapping):
            return None
        if previous.get("parser_version") != PARSER_VERSION:
            return None
        expected_batch_id = deterministic_target_batch_id(
            fetch.target_key,
            fetch.content_hash,
            PARSER_VERSION,
        )
        if previous.get("batch_id") != expected_batch_id:
            return None
        return previous

    @staticmethod
    def _inventory_rows(
        target_type: str,
        paths: Iterable[str],
        *,
        competition_id: Optional[int] = None,
        source_season_key: Optional[str] = None,
    ) -> tuple[list[dict[str, Any]], tuple[str, ...]]:
        coverage = classify_paths(target_type, paths)
        rows: list[dict[str, Any]] = []
        for disposition, values in (
            ("typed", coverage.typed),
            ("raw_only", coverage.raw_only),
            ("excluded", coverage.excluded),
            ("unknown", coverage.unknown),
        ):
            rows.extend(
                {
                    "target_type": target_type,
                    # str() keeps the column object-typed: an int column with
                    # NaN gaps floats to '53.0' spellings on write.
                    "competition_id": (
                        None if competition_id is None else str(competition_id)
                    ),
                    "source_season_key": source_season_key,
                    "json_path": path,
                    "disposition": disposition,
                }
                for path in values
            )
        return rows, coverage.unknown

    @staticmethod
    def _failed_profile_fetch(
        competition_id: int,
        error: BaseException,
        observed_at: datetime,
    ) -> FetchResult:
        target = canonicalize_target("leagues", {"id": competition_id})
        return FetchResult(
            outcome=FetchOutcome.RETRYABLE_FAILURE,
            target_key=target.target_key,
            url=target.canonical_url,
            http_status=None,
            json_data=None,
            body=None,
            attempts=0,
            retries=0,
            cache_hit=False,
            stale=False,
            terminal=False,
            etag=None,
            last_modified=None,
            raw_uri=None,
            content_hash=None,
            fetched_at=observed_at.isoformat(),
            encoded_bytes=0,
            decoded_bytes=0,
            direct_bytes=0,
            proxy_bytes=0,
            error=f"{type(error).__name__}: {error}",
        )

    @staticmethod
    def _profile_evidence(
        competition: CompetitionRef,
        *,
        catalog_fingerprint: str,
        conflict_fields: Sequence[str],
        previous: Optional[CompetitionScopeEvidence],
        fetch: FetchResult,
        observed_at: datetime,
    ) -> tuple[
        CompetitionScopeEvidence,
        ScopeClassification,
        Optional[Mapping[str, Any]],
    ]:
        same_catalog = (
            previous is not None
            and previous.catalog_fingerprint == catalog_fingerprint
        )
        miss_count = previous.authoritative_miss_count if same_catalog else 0
        probe_attempt_count = _next_profile_attempt(
            previous,
            catalog_fingerprint=catalog_fingerprint,
        )
        profile_target_key = fetch.target_key or canonicalize_target(
            "leagues", {"id": competition.competition_id}
        ).target_key
        successful_outcome = fetch.outcome in {
            FetchOutcome.SUCCESS,
            FetchOutcome.NOT_MODIFIED,
        }
        if successful_outcome and isinstance(fetch.data, Mapping):
            try:
                profile = competition_from_league_payload(fetch.data)
                classification = classify_competition(competition, profile)
            except (CatalogShapeError, TypeError, ValueError) as exc:
                classification = ScopeClassification(
                    competition,
                    ScopeDecision.REVIEW_REQUIRED,
                    f"invalid identity-matching profile: {type(exc).__name__}: {exc}",
                    "review_invalid_profile",
                )
                evidence = CompetitionScopeEvidence(
                    competition_id=competition.competition_id,
                    catalog_name=competition.name,
                    profile_name=None,
                    source_gender=None,
                    source_age_group=None,
                    source_type=None,
                    probe_status=ProbeStatus.INVALID,
                    decision=classification.decision,
                    reason=classification.reason,
                    policy_rule=classification.policy_rule,
                    classifier_version=CLASSIFIER_VERSION,
                    profile_target_key=profile_target_key,
                    profile_content_hash=fetch.content_hash,
                    catalog_fingerprint=catalog_fingerprint,
                    authoritative_miss_count=miss_count,
                    next_probe_at=observed_at + _PROFILE_REVIEW_INTERVAL,
                    observed_at=observed_at,
                    probe_attempt_count=0,
                )
                return evidence, classification, None
            if conflict_fields:
                classification = ScopeClassification(
                    profile,
                    ScopeDecision.REVIEW_REQUIRED,
                    "conflicting allLeagues metadata: "
                    + ",".join(conflict_fields),
                    "review_catalog_conflict",
                )
            next_probe_at = (
                observed_at + _PROFILE_REVIEW_INTERVAL
                if classification.decision
                in {ScopeDecision.EXCLUDED, ScopeDecision.REVIEW_REQUIRED}
                else None
            )
            evidence = CompetitionScopeEvidence(
                competition_id=competition.competition_id,
                catalog_name=competition.name,
                profile_name=profile.name,
                source_gender=profile.gender,
                source_age_group=profile.age_group,
                source_type=profile.competition_type,
                probe_status=ProbeStatus.SUCCESS,
                decision=classification.decision,
                reason=classification.reason,
                policy_rule=classification.policy_rule,
                classifier_version=CLASSIFIER_VERSION,
                profile_target_key=profile_target_key,
                profile_content_hash=fetch.content_hash,
                catalog_fingerprint=catalog_fingerprint,
                authoritative_miss_count=0,
                next_probe_at=next_probe_at,
                observed_at=observed_at,
                probe_attempt_count=0,
            )
            payload = (
                fetch.data
                if classification.decision == ScopeDecision.INCLUDED
                else None
            )
            return evidence, classification, payload

        source_validated_null = (
            fetch.json_data is None
            and fetch.http_status is not None
            and (
                fetch.http_status == 304
                or 200 <= fetch.http_status <= 299
            )
        )
        authoritative_absence = (
            fetch.outcome == FetchOutcome.NOT_AVAILABLE
            and fetch.attempts > 0
            and not fetch.stale
            and (fetch.http_status in {204, 404} or source_validated_null)
        )
        if authoritative_absence:
            miss_count += 1
            if miss_count >= 2:
                classification = ScopeClassification(
                    competition,
                    ScopeDecision.EXCLUDED,
                    "identity-matching /leagues profile was authoritatively absent twice",
                    "exclude_dead_profile",
                )
                probe_status = ProbeStatus.DEAD
                next_probe_at = None
            else:
                classification = ScopeClassification(
                    competition,
                    ScopeDecision.PENDING_PROBE,
                    "identity-matching /leagues profile was authoritatively absent once",
                    "probe_not_found",
                )
                probe_status = ProbeStatus.NOT_FOUND
                next_probe_at = observed_at + profile_probe_delay(
                    probe_attempt_count, competition.competition_id
                )
        else:
            classification = ScopeClassification(
                competition,
                ScopeDecision.PENDING_PROBE,
                "identity-matching /leagues profile probe is pending after a transient failure",
                "probe_retryable",
            )
            probe_status = ProbeStatus.PENDING
            next_probe_at = observed_at + profile_probe_delay(
                probe_attempt_count,
                competition.competition_id,
                retry_after=fetch.retry_after,
            )
        carried = previous if same_catalog else None
        evidence = CompetitionScopeEvidence(
            competition_id=competition.competition_id,
            catalog_name=competition.name,
            profile_name=carried.profile_name if carried else None,
            source_gender=carried.source_gender if carried else None,
            source_age_group=carried.source_age_group if carried else None,
            source_type=carried.source_type if carried else None,
            probe_status=probe_status,
            decision=classification.decision,
            reason=classification.reason,
            policy_rule=classification.policy_rule,
            classifier_version=CLASSIFIER_VERSION,
            profile_target_key=profile_target_key,
            profile_content_hash=fetch.content_hash,
            catalog_fingerprint=catalog_fingerprint,
            authoritative_miss_count=miss_count,
            next_probe_at=next_probe_at,
            observed_at=observed_at,
            probe_attempt_count=probe_attempt_count,
        )
        return evidence, classification, None

    def _persist_profile_evidence(
        self,
        fetch: FetchResult,
        evidence: CompetitionScopeEvidence,
    ) -> list[str]:
        row = {
            **asdict(evidence),
            "competition_id": str(evidence.competition_id),
            "discovery_run_id": self.run_id,
            "_observed_at": evidence.observed_at,
        }
        return self._commit_for_fetch(
            fetch,
            target_type="competition_profile",
            status=ManifestStatus.SUCCESS,
            competition_id=evidence.competition_id,
            entity_id=evidence.competition_id,
            datasets=(
                TableRows(
                    SCOPE_OBSERVATIONS_TABLE,
                    (row,),
                    "competition_scope_observations",
                ),
            ),
            expected_counts={"competition_scope_observations": 1},
            capabilities={
                "probe_status": evidence.probe_status.value,
                "scope_decision": evidence.decision.value,
                "authoritative_miss_count": evidence.authoritative_miss_count,
            },
            error_code=(
                None
                if evidence.probe_status == ProbeStatus.SUCCESS
                else f"profile_{evidence.probe_status.value}"
            ),
            observation_id=f"{self.run_id}:{evidence.competition_id}",
            retry_after=evidence.next_probe_at,
        )

    def _revalidate_included_profile(
        self,
        classification: ScopeClassification,
        fetch: FetchResult,
    ) -> tuple[ScopeClassification, list[str]]:
        """Reclassify a cached inclusion from the root payload used for fan-out.

        First-seen/due profiles were already classified and persisted by
        ``discover_catalog``.  Cached included evidence is different: season
        discovery necessarily fetches a newer ``/leagues`` root, so that root
        must replace the cached policy decision before any child target is
        scheduled.  Failed validation is persisted through the same bounded
        probe ladder as catalog-time probing.
        """

        competition_id = classification.competition.competition_id
        if classification.decision != ScopeDecision.INCLUDED:
            return classification, []
        # Direct/legacy callers may supply a trusted classification without
        # running catalog discovery on this service.  The stale-evidence risk
        # exists only for an inclusion loaded into this catalog context.
        if competition_id not in self._catalog_refs:
            return classification, []
        if self._catalog_profile_fetches.get(competition_id) is fetch:
            return classification, []

        catalog = self._catalog_refs.get(
            competition_id, classification.competition
        )
        catalog_fingerprint = self._catalog_fingerprints.get(
            competition_id, _catalog_fingerprint(catalog)
        )
        previous = self._catalog_evidence.get(competition_id)
        if previous is None:
            previous = self.repository.latest_scope_evidence(
                [competition_id]
            ).get(competition_id)
        evidence, revalidated, payload = self._profile_evidence(
            catalog,
            catalog_fingerprint=catalog_fingerprint,
            conflict_fields=self._catalog_conflict_fields.get(
                competition_id, ()
            ),
            previous=previous,
            fetch=fetch,
            observed_at=utc_now(),
        )
        paths = self._persist_profile_evidence(fetch, evidence)
        # Scope evidence must reach storage no later than the fan-out it
        # authorizes -- but that ordering is the commit buffer's own invariant,
        # not something a per-competition flush has to buy.  Evidence enters the
        # buffer before any season or transfer row of the same competition, and
        # ``flush`` writes every buffered table before the manifest, so a crash
        # can only lose visibility of both together: manifest-gated ``*_current``
        # views never expose a child whose evidence was not written.  Flushing
        # here instead cost one Iceberg commit per included league -- 450 of them
        # in a production wave, median 16 s apart, 2.3 h of the window (#1163).
        # Read-your-writes inside the run does not depend on the flush either:
        # ``_catalog_evidence`` answers the only lookup that would otherwise hit
        # ``latest_scope_evidence`` in Trino.
        self._catalog_evidence[competition_id] = evidence
        if payload is not None:
            self._catalog_profile_fetches[competition_id] = fetch
        return revalidated, paths

    def discover_catalog(self, *, wave_store: Optional[WaveStore] = None) -> CatalogResult:
        result = OperationResult("competition_catalog", attempted=1)
        self._catalog_profile_fetches = {}
        # Bounded WaveProfiles views are bound to their exact catalog
        # generation: every discover_catalog entry invalidates the view any
        # previous generation returned.
        self._catalog_view_ref = None
        self._catalog_refs = {}
        self._catalog_fingerprints = {}
        self._catalog_conflict_fields = {}
        self._catalog_evidence = {}
        try:
            fetch = self._fetch("allLeagues")
        except Exception as exc:
            result.errors.append(f"allLeagues: {type(exc).__name__}: {exc}")
            return CatalogResult(result)
        # STALE_REPLAY means source validation failed and transport supplied
        # an older last-good body. Calling it a new complete catalog could
        # tombstone competitions based only on an old cache, so fail closed.
        # A real source-validated 304 remains authoritative below.
        if fetch.outcome == FetchOutcome.STALE_REPLAY:
            self._commit_for_fetch(
                fetch,
                target_type="all_leagues",
                status=ManifestStatus.RETRYABLE_FAILURE,
                error_code="stale_catalog_replay",
                error=fetch.error or "allLeagues source validation failed",
            )
            result.retryable.append(fetch.url)
            result.metadata["stale_replay_rejected"] = True
            return CatalogResult(result, fetch=fetch)
        if not fetch.ok:
            self._commit_for_fetch(fetch, target_type="all_leagues")
            self._record_failure(result, fetch.url, fetch)
            return CatalogResult(result, fetch=fetch)
        try:
            discovery = discover_competitions(fetch.data)
            if discovery.issues:
                raise CatalogShapeError(
                    "invalid catalog entries: "
                    + "; ".join(issue.message for issue in discovery.issues)
                )
            paths = (
                inventory_json_paths(fetch.data)
                if self._should_collect_field_inventory(fetch.target_key)
                else ()
            )
            inventory, unknown = self._collect_inventory(
                "all_leagues",
                fetch.data,
                target_key=fetch.target_key,
                precomputed_paths=paths,
            )
            if unknown:
                raise CatalogShapeError(
                    f"unclassified allLeagues JSON paths: {list(unknown)}"
                )
            for row in inventory:
                row["discovery_run_id"] = self.run_id

            conflicts = {item.competition_id: item for item in discovery.conflicts}
            # Each validated discovery is a new catalog snapshot even when a
            # 304 reuses an older immutable body.  Source fetch time remains
            # in the manifest; ordering/tombstone logic uses observation time.
            observed = utc_now()
            rows: list[dict[str, Any]] = []
            current_ids = {item.competition_id for item in discovery.competitions}
            authoritative_observation = (
                self.mode != RunMode.REPLAY
                and fetch.outcome in {FetchOutcome.SUCCESS, FetchOutcome.NOT_MODIFIED}
                and fetch.attempts > 0
                and not fetch.stale
            )
            # Offline replay reparses cached v2 bytes for migration/validation,
            # but cannot prove a new source observation and therefore cannot
            # advance the two-complete-absence tombstone policy.
            previous_snapshots = (
                self.repository.previous_catalog_snapshots(2)
                if authoritative_observation
                else []
            )
            tombstoned_ids = (
                tombstones_after_two_absences(
                    previous_snapshots[0], previous_snapshots[1], current_ids
                )
                if len(previous_snapshots) >= 2
                else set()
            )
            result.metadata["authoritative_source_observation"] = (
                authoritative_observation
            )

            latest_evidence = self.repository.latest_scope_evidence(current_ids)
            fingerprints = {
                item.competition_id: _catalog_fingerprint(
                    item,
                    (
                        conflicts[item.competition_id].variants
                        if item.competition_id in conflicts
                        else ()
                    ),
                )
                for item in discovery.competitions
            }
            self._catalog_refs = {
                item.competition_id: item for item in discovery.competitions
            }
            self._catalog_fingerprints = dict(fingerprints)
            self._catalog_conflict_fields = {
                competition_id: conflict.fields
                for competition_id, conflict in conflicts.items()
            }
            self._catalog_evidence = dict(latest_evidence)
            due = [
                item
                for item in discovery.competitions
                if _profile_probe_due(
                    latest_evidence.get(item.competition_id),
                    catalog_fingerprint=fingerprints[item.competition_id],
                    observed_at=observed,
                )
            ]
            try:
                profile_requests = [
                    (
                        str(item.competition_id),
                        "leagues",
                        {"id": item.competition_id},
                    )
                    for item in due
                ]
                if wave_store is None:
                    fetched_profiles = self._fetch_many(profile_requests)
                else:
                    fetched_profiles = self._fetch_many(
                        profile_requests, wave_store=wave_store
                    )
            except BudgetExceeded as exc:
                if wave_store is None:
                    fetched_profiles = {
                        str(item.competition_id): exc for item in due
                    }
                else:
                    fetched_profiles = WaveMap(wave_store)
                    for item in due:
                        fetched_profiles[str(item.competition_id)] = exc

            classifications: list[ScopeClassification] = []
            profile_payloads: dict[int, Mapping[str, Any]] | WaveProfiles = {}
            if wave_store is not None:
                profile_payloads = WaveProfiles(WaveMap(wave_store), wave_store)
                # Weakref only: the service must never pin a view (and through
                # it a closed store) with a strong reference.
                self._catalog_view_ref = weakref.ref(profile_payloads)
            catalog_evidence = self._catalog_evidence
            due_ids = {item.competition_id for item in due}
            for competition in discovery.competitions:
                conflict = conflicts.get(competition.competition_id)
                previous = latest_evidence.get(competition.competition_id)
                if competition.competition_id in due_ids:
                    fetched = fetched_profiles.get(str(competition.competition_id))
                    profile_fetch = (
                        fetched
                        if isinstance(fetched, FetchResult)
                        else self._failed_profile_fetch(
                            competition.competition_id,
                            fetched
                            if isinstance(fetched, BaseException)
                            else RuntimeError("profile probe returned no result"),
                            observed,
                        )
                    )
                    evidence, classification, payload = self._profile_evidence(
                        competition,
                        catalog_fingerprint=fingerprints[competition.competition_id],
                        conflict_fields=(conflict.fields if conflict else ()),
                        previous=previous,
                        fetch=profile_fetch,
                        observed_at=observed,
                    )
                    result.tables.extend(
                        self._persist_profile_evidence(profile_fetch, evidence)
                    )
                    catalog_evidence[competition.competition_id] = evidence
                    self._catalog_evidence[competition.competition_id] = evidence
                    if payload is not None:
                        if wave_store is not None:
                            # Alias the bytes already spooled by _fetch_many;
                            # do not cache all fetches on the service here.
                            profile_payloads.fetches.link(
                                str(competition.competition_id),
                                fetched_profiles.offset(
                                    str(competition.competition_id)
                                ),
                            )
                        else:
                            profile_payloads[competition.competition_id] = payload
                            self._catalog_profile_fetches[
                                competition.competition_id
                            ] = profile_fetch
                elif previous is not None:
                    classification = _classification_from_evidence(
                        competition, previous
                    )
                    catalog_evidence[competition.competition_id] = previous
                    self._catalog_evidence[competition.competition_id] = previous
                else:  # defensive: every missing evidence item is due
                    classification = classify_competition(competition)
                classifications.append(classification)
                rows.append(
                    {
                        **asdict(competition),
                        "competition_id": str(competition.competition_id),
                        "presentation_slug": competition.presentation_slug,
                        "scope_decision": classification.decision.value,
                        "scope_reason": classification.reason,
                        "scope_policy_rule": classification.policy_rule,
                        "has_catalog_conflict": conflict is not None,
                        "is_tombstoned": False,
                        "tombstone_reason": None,
                        "conflict_fields_json": _json(
                            conflict.fields if conflict else ()
                        ),
                        "discovery_run_id": self.run_id,
                        "discovery_date": observed.date().isoformat(),
                    }
                )
            if due:
                # Profile raw objects are stored by transport, and these
                # evidence rows/manifests must be durable before the catalog
                # snapshot can authorize any downstream fan-out.
                result.tables.extend(self.repository.flush())
            rows.extend(
                {
                    "competition_id": str(competition_id),
                    "name": None,
                    "presentation_slug": str(competition_id),
                    "scope_decision": ScopeDecision.EXCLUDED.value,
                    "scope_reason": "absent from two consecutive complete catalogs",
                    "scope_policy_rule": "two_snapshot_tombstone",
                    "has_catalog_conflict": False,
                    "is_tombstoned": True,
                    "tombstone_reason": "two_consecutive_complete_absences",
                    "conflict_fields_json": _json([]),
                    "discovery_run_id": self.run_id,
                    "discovery_date": observed.date().isoformat(),
                }
                for competition_id in sorted(tombstoned_ids)
            )
            datasets = [
                TableRows("fotmob_competitions", rows, "competitions"),
                TableRows(
                    "fotmob_field_inventory",
                    inventory,
                    "field_inventory",
                    partition_cols=("target_type",),
                ),
            ]
            paths_written = self._commit_for_fetch(
                fetch,
                target_type="all_leagues",
                datasets=datasets,
                expected_counts={"competitions": len(rows)},
                capabilities={
                    "unique_competitions": len(discovery.competitions),
                    "catalog_conflicts": len(discovery.conflicts),
                    "catalog_issues": len(discovery.issues),
                    "tombstones": len(tombstoned_ids),
                },
                unknown_paths=unknown,
            )
            result.tables.extend(paths_written)
            result.succeeded = len(discovery.competitions)
            result.review_required = sum(
                item.decision == ScopeDecision.REVIEW_REQUIRED
                for item in classifications
            )
            result.counts.update(
                {
                    "competitions": len(discovery.competitions),
                    "included": sum(
                        item.decision == ScopeDecision.INCLUDED
                        for item in classifications
                    ),
                    "excluded": sum(
                        item.decision == ScopeDecision.EXCLUDED
                        for item in classifications
                    ),
                    "review_required": result.review_required,
                    "pending_probe": sum(
                        item.decision == ScopeDecision.PENDING_PROBE
                        for item in classifications
                    ),
                    "conflicts": len(discovery.conflicts),
                    "tombstones": len(tombstoned_ids),
                    "json_paths": len(paths),
                }
            )
            return CatalogResult(
                result,
                discovery,
                tuple(classifications),
                fetch,
                profile_payloads,
                catalog_evidence,
            )
        except Exception as exc:
            result.errors.append(f"allLeagues parse: {type(exc).__name__}: {exc}")
            self._commit_for_fetch(
                fetch,
                target_type="all_leagues",
                status=_failure_status(exc),
                error_code=type(exc).__name__,
                error=str(exc),
            )
            return CatalogResult(result, fetch=fetch)

    def discover_competition(
        self,
        classification: ScopeClassification,
        *,
        prefetched: Optional[FetchResult] = None,
    ) -> CompetitionDiscoveryResult:
        competition = classification.competition
        result = OperationResult(
            "competition_seasons",
            attempted=1,
            metadata={"competition_id": competition.competition_id},
        )
        if classification.decision != ScopeDecision.INCLUDED:
            target = canonicalize_target("leagues", {"id": competition.competition_id})
            commit = TargetCommit(
                run_id=self.run_id,
                target_type="competition_seasons",
                target_key=target.target_key,
                competition_id=str(competition.competition_id),
                entity_id=str(competition.competition_id),
                status=(
                    ManifestStatus.EXCLUDED
                    if classification.decision == ScopeDecision.EXCLUDED
                    else (
                        ManifestStatus.REVIEW_REQUIRED
                        if classification.decision == ScopeDecision.REVIEW_REQUIRED
                        else ManifestStatus.RETRYABLE_FAILURE
                    )
                ),
                exclusions=(
                    {
                        "decision": classification.decision.value,
                        "reason": classification.reason,
                        "rule": classification.policy_rule,
                    },
                ),
            )
            self.repository.record(commit)
            result.skipped = 1
            if classification.decision == ScopeDecision.REVIEW_REQUIRED:
                result.review_required = 1
            return CompetitionDiscoveryResult(competition, classification, result)

        try:
            fetch = prefetched or self._fetch(
                "leagues", {"id": competition.competition_id}
            )
        except Exception as exc:
            result.errors.append(f"competition {competition.competition_id}: {exc}")
            return CompetitionDiscoveryResult(competition, classification, result)
        try:
            classification, evidence_tables = self._revalidate_included_profile(
                classification, fetch
            )
            result.tables.extend(evidence_tables)
            competition = classification.competition
        except Exception as exc:
            failed_classification = ScopeClassification(
                competition,
                ScopeDecision.REVIEW_REQUIRED,
                "fresh profile evidence could not be persisted",
                "review_profile_evidence_persistence",
            )
            result.errors.append(
                f"competition {competition.competition_id} profile evidence: "
                f"{type(exc).__name__}: {exc}"
            )
            return CompetitionDiscoveryResult(
                competition, failed_classification, result, fetch=fetch
            )
        if classification.decision != ScopeDecision.INCLUDED:
            result.skipped = 1
            result.metadata["scope_decision"] = classification.decision.value
            if classification.decision == ScopeDecision.REVIEW_REQUIRED:
                result.review_required = 1
            return CompetitionDiscoveryResult(
                competition, classification, result, fetch=fetch
            )
        if not fetch.ok:
            if fetch.outcome == FetchOutcome.NOT_AVAILABLE:
                # Dead catalog entry (#1070): allLeagues keeps advertising the
                # id while ``/leagues`` answers a null body (placeholder/promo
                # competitions) or 204/404. That is a fact about the source's
                # catalog, not a collection failure. The entry stays advertised
                # so every cycle re-proves the absence for free (304
                # revalidation of the cached null).
                self._commit_for_fetch(
                    fetch,
                    target_type="competition_seasons",
                    status=ManifestStatus.EXCLUDED,
                    competition_id=competition.competition_id,
                    entity_id=competition.competition_id,
                    exclusions=(
                        {
                            "reason": "dead_catalog_entry",
                            "competition_id": str(competition.competition_id),
                        },
                    ),
                    error_code="source_dead_catalog_entry",
                    error="advertised competition serves no season payload",
                )
                result.not_available += 1
                result.metadata["intentional_not_available"] = (
                    int(result.metadata.get("intentional_not_available", 0)) + 1
                )
                return CompetitionDiscoveryResult(
                    competition, classification, result, fetch=fetch
                )
            self._commit_for_fetch(
                fetch,
                target_type="competition_seasons",
                competition_id=competition.competition_id,
                entity_id=competition.competition_id,
            )
            self._record_failure(result, fetch.url, fetch)
            return CompetitionDiscoveryResult(
                competition, classification, result, fetch=fetch
            )

        try:
            seasons = parse_seasons(fetch.data, competition)
            selected = next((item for item in seasons if item.is_selected), None)
            calendar_available = True
            try:
                bundle = (
                    parse_season_bundle(
                        fetch.data,
                        ScopeRef.from_season(selected),
                        include_json_paths=self._should_collect_field_inventory(
                            fetch.target_key
                        ),
                    )
                    if selected is not None
                    else None
                )
            except CalendarMissingError:
                if self.mode == RunMode.REPLAY or not _is_calendar_unavailable_stub(fetch.data):
                    raise
                # Discovery publishes valid season metadata, not a fabricated
                # empty bundle. The actual season attempt stays incomplete.
                bundle = None
                calendar_available = False
            inventory: list[dict[str, Any]] = []
            unknown: tuple[str, ...] = ()
            if selected is not None:
                blocking = [
                    issue
                    for issue in (bundle.issues if bundle is not None else ())
                    if issue.code in _BLOCKING_PARSE_ISSUES
                ]
                inventory, unknown = self._collect_inventory(
                    "league_season",
                    fetch.data,
                    target_key=fetch.target_key,
                    precomputed_paths=(
                        bundle.json_paths
                        if bundle is not None and bundle.json_paths
                        else None
                    ),
                    competition_id=competition.competition_id,
                    source_season_key=selected.source_season_key,
                )
                if blocking or unknown:
                    reasons = [
                        f"{issue.code}@{issue.path}: {issue.message}"
                        for issue in blocking
                    ] + [f"unknown_path:{path}" for path in unknown]
                    raise CatalogShapeError("; ".join(reasons))
                for row in inventory:
                    row["discovery_run_id"] = self.run_id
            history_by_key = {
                str(item.get("seasonName")): item
                for item in (fetch.data.get("seasons") or [])
                if isinstance(item, Mapping) and item.get("seasonName") is not None
            }
            stat_links_by_key = {
                str(item.get("Name")): item
                for item in (
                    (fetch.data.get("stats") or {}).get("seasonStatLinks") or []
                )
                if isinstance(item, Mapping) and item.get("Name") is not None
            }
            history_rows = [
                {
                    "competition_id": str(competition.competition_id),
                    "history_season_label": str(item.get("seasonName")),
                    "winner_id": (item.get("winner") or {}).get("id"),
                    "winner_name": (item.get("winner") or {}).get("name"),
                    "runner_up_id": (item.get("loser") or {}).get("id"),
                    "runner_up_name": (item.get("loser") or {}).get("name"),
                    "season_history_json": item,
                    "discovered_at": _aware_datetime(fetch.fetched_at) or utc_now(),
                    "discovery_run_id": self.run_id,
                }
                for item in (fetch.data.get("seasons") or [])
                if isinstance(item, Mapping) and item.get("seasonName") is not None
            ]
            rows = [
                {
                    **asdict(season),
                    "competition_id": str(season.competition_id),
                    "source_slug": fetch.data.get("seostr"),
                    "winner_id": (
                        (
                            history_by_key.get(season.source_season_key, {}).get(
                                "winner"
                            )
                            or {}
                        ).get("id")
                    ),
                    "winner_name": (
                        (
                            history_by_key.get(season.source_season_key, {}).get(
                                "winner"
                            )
                            or {}
                        ).get("name")
                    ),
                    "runner_up_id": (
                        (
                            history_by_key.get(season.source_season_key, {}).get(
                                "loser"
                            )
                            or {}
                        ).get("id")
                    ),
                    "runner_up_name": (
                        (
                            history_by_key.get(season.source_season_key, {}).get(
                                "loser"
                            )
                            or {}
                        ).get("name")
                    ),
                    "season_history_json": history_by_key.get(season.source_season_key),
                    "stat_link_json": stat_links_by_key.get(season.source_season_key),
                    "discovered_at": _aware_datetime(fetch.fetched_at) or utc_now(),
                    "discovery_run_id": self.run_id,
                }
                for season in seasons
            ]
            paths_written = self._commit_for_fetch(
                fetch,
                target_type="competition_seasons",
                competition_id=competition.competition_id,
                entity_id=competition.competition_id,
                # A re-parse of unchanged bytes is a new observation, not the
                # stored one (#1234).
                observation_id=f"seasons-parser:{SEASONS_PARSER_VERSION}",
                datasets=[
                    TableRows(
                        "fotmob_competition_seasons",
                        rows,
                        "competition_seasons",
                    ),
                    TableRows(
                        "fotmob_competition_season_history",
                        history_rows,
                        "competition_season_history",
                        partition_cols=("competition_id",),
                    ),
                    TableRows(
                        "fotmob_field_inventory",
                        inventory,
                        "field_inventory",
                        partition_cols=("target_type",),
                    ),
                ],
                expected_counts={
                    "competition_seasons": len(seasons),
                    "competition_season_history": len(history_rows),
                },
                capabilities={
                    "selected_season": (
                        selected.source_season_key if selected else None
                    ),
                    "json_paths": len(inventory),
                    "calendar_available": calendar_available,
                },
                unknown_paths=unknown,
            )
            result.tables.extend(paths_written)
            result.succeeded = len(seasons)
            result.counts["seasons"] = len(seasons)
            result.metadata["calendar_available"] = calendar_available
            return CompetitionDiscoveryResult(
                competition,
                classification,
                result,
                seasons,
                bundle,
                fetch,
            )
        except Exception as exc:
            result.errors.append(
                f"competition {competition.competition_id} seasons: "
                f"{type(exc).__name__}: {exc}"
            )
            self._commit_for_fetch(
                fetch,
                target_type="competition_seasons",
                status=_failure_status(exc),
                competition_id=competition.competition_id,
                entity_id=competition.competition_id,
                error_code=type(exc).__name__,
                error=str(exc),
            )
            return CompetitionDiscoveryResult(
                competition, classification, result, fetch=fetch
            )

    def discover_competitions(
        self,
        classifications: Sequence[ScopeClassification],
        *,
        profile_payloads: Optional[Mapping[int, Mapping[str, Any]]] = None,
        wave_store: Optional[WaveStore] = None,
        fresh_reuse_ttl: Optional[timedelta] = None,
    ) -> list[CompetitionDiscoveryResult] | Iterator[CompetitionDiscoveryResult]:
        """Fetch included competition roots concurrently, commit sequentially.

        Normal callers keep receiving a list.  Only the bounded runner passes
        ``wave_store`` together with the exact ``WaveProfiles`` mapping
        returned by this run's :meth:`discover_catalog`; it then receives a
        one-pass iterator of :class:`CompetitionDiscoveryResult` that reuses
        catalog roots by spool offset instead of holding them all in memory.
        """

        view_ref = getattr(self, "_catalog_view_ref", None)
        live_view = view_ref() if view_ref is not None else None
        if wave_store is not None and isinstance(profile_payloads, WaveProfiles):
            # Fail closed before reuse: a stale view from an older generation
            # or a foreign view that merely shares this store must never
            # supply evidence; the valid empty view of the live generation
            # passes this identity check unchanged.
            if (
                live_view is not profile_payloads
                or profile_payloads.store is not wave_store
            ):
                raise ValueError(
                    "profile_payloads is a stale or foreign WaveProfiles view "
                    "for this catalog generation; refusing bounded reuse"
                )
        bounded = (
            wave_store is not None
            and isinstance(profile_payloads, WaveProfiles)
            and profile_payloads.store is wave_store
            and live_view is profile_payloads
        )
        results = self._iter_competition_discoveries(
            classifications,
            profile_payloads=profile_payloads,
            wave_store=wave_store if bounded else None,
            fresh_reuse_ttl=fresh_reuse_ttl,
        )
        if bounded:
            return results
        return list(results)

    def _is_fresh_discovery_candidate(
        self,
        item: ScopeClassification,
        *,
        fresh_reuse_ttl: timedelta,
        now: datetime,
    ) -> bool:
        if (
            fresh_reuse_ttl <= timedelta(0)
            or item.decision != ScopeDecision.INCLUDED
            or getattr(self.transport, "raw_store", None) is None
        ):
            return False
        competition_id = item.competition.competition_id
        evidence = self._catalog_evidence.get(competition_id)
        if (
            evidence is None
            or evidence.decision != ScopeDecision.INCLUDED
            or evidence.classifier_version != CLASSIFIER_VERSION
            or evidence.catalog_fingerprint
            != self._catalog_fingerprints.get(competition_id)
        ):
            return False
        previous = self.repository.latest_entity_success(
            "competition_seasons", competition_id
        )
        if not previous or previous.get("stale") or not previous.get("content_hash"):
            return False
        validated = _validated_at(previous)
        return (
            validated is not None
            and timedelta(0) <= now - validated < fresh_reuse_ttl
        )

    def _try_reuse_fresh_competition(
        self,
        item: ScopeClassification,
        *,
        fresh_reuse_ttl: timedelta,
        now: datetime,
    ) -> Optional[CompetitionDiscoveryResult]:
        if not self._is_fresh_discovery_candidate(
            item, fresh_reuse_ttl=fresh_reuse_ttl, now=now
        ):
            return None
        competition = item.competition
        competition_id = competition.competition_id
        previous = self.repository.latest_entity_success(
            "competition_seasons", competition_id
        )
        if not previous:
            return None
        try:
            replayed = self.transport.replay_json("leagues", {"id": competition_id})
        except Exception:
            return None
        if (
            not replayed.ok
            or replayed.attempts != 0
            or not isinstance(replayed.data, Mapping)
            or not replayed.content_hash
            or replayed.content_hash != previous.get("content_hash")
        ):
            return None
        expected_batch_id = deterministic_target_batch_id(
            replayed.target_key,
            replayed.content_hash,
            PARSER_VERSION,
            f"seasons-parser:{SEASONS_PARSER_VERSION}",
        )
        if previous.get("batch_id") != expected_batch_id:
            return None
        try:
            seasons = parse_seasons(replayed.data, competition)
            selected = next((season for season in seasons if season.is_selected), None)
            calendar_available = True
            try:
                bundle = (
                    parse_season_bundle(
                        replayed.data,
                        ScopeRef.from_season(selected),
                        include_json_paths=False,
                    )
                    if selected is not None
                    else None
                )
            except CalendarMissingError:
                if self.mode == RunMode.REPLAY or not _is_calendar_unavailable_stub(
                    replayed.data
                ):
                    return None
                bundle = None
                calendar_available = False
            if selected is not None and bundle is not None:
                if any(
                    issue.code in _BLOCKING_PARSE_ISSUES for issue in bundle.issues
                ):
                    return None
        except Exception:
            return None
        operation = OperationResult(
            "competition_seasons",
            attempted=1,
            succeeded=len(seasons),
            skipped=1,
            counts={"seasons": len(seasons)},
            metadata={
                "competition_id": competition_id,
                "calendar_available": calendar_available,
                "reused_fresh_discovery": True,
            },
        )
        return CompetitionDiscoveryResult(
            competition,
            item,
            operation,
            seasons,
            bundle,
            replayed,
        )

    def _iter_competition_discoveries(
        self,
        classifications: Sequence[ScopeClassification],
        *,
        profile_payloads: Optional[Mapping[int, Mapping[str, Any]]] = None,
        wave_store: Optional[WaveStore] = None,
        fresh_reuse_ttl: Optional[timedelta] = None,
    ) -> Iterator[CompetitionDiscoveryResult]:
        """Yield results in caller order; shared by list and bounded callers."""

        bounded = wave_store is not None
        supplied_profiles = profile_payloads or {}
        reusable: dict[str, FetchResult] = {}
        reusable_keys: set[str] = set()
        fresh_candidate_ids: set[int] = set()
        fresh_now = (
            utc_now()
            if fresh_reuse_ttl is not None and fresh_reuse_ttl > timedelta(0)
            else None
        )
        for item in classifications:
            if item.decision != ScopeDecision.INCLUDED:
                continue
            competition_id = item.competition.competition_id
            if bounded:
                # Reuse catalog roots by key metadata only (cheap WaveProfiles
                # membership); never materialize a dict of all FetchResults.
                if competition_id in supplied_profiles:
                    reusable_keys.add(str(competition_id))
                    continue
            else:
                saved = self._catalog_profile_fetches.get(competition_id)
                supplied = supplied_profiles.get(competition_id)
                if (
                    saved is not None
                    and supplied is not None
                    and (saved.data is supplied or saved.data == supplied)
                ):
                    reusable[str(competition_id)] = saved
                    continue
            if (
                fresh_now is not None
                and fresh_reuse_ttl is not None
                and self._is_fresh_discovery_candidate(
                    item, fresh_reuse_ttl=fresh_reuse_ttl, now=fresh_now
                )
            ):
                fresh_candidate_ids.add(competition_id)
        requests = [
            (
                str(item.competition.competition_id),
                "leagues",
                {"id": item.competition.competition_id},
            )
            for item in classifications
            if item.decision == ScopeDecision.INCLUDED
            and str(item.competition.competition_id) not in reusable
            and str(item.competition.competition_id) not in reusable_keys
            and item.competition.competition_id not in fresh_candidate_ids
        ]
        try:
            if bounded:
                fetched = self._fetch_many(requests, wave_store=wave_store)
            else:
                fetched = self._fetch_many(requests)
        except BudgetExceeded as exc:
            if bounded:
                fetched = WaveMap(wave_store)
                for key, _, _ in requests:
                    fetched[key] = exc
            else:
                fetched = {
                    str(item.competition.competition_id): exc
                    for item in classifications
                    if item.decision == ScopeDecision.INCLUDED
                }
        if not bounded:
            fetched.update(reusable)
        preload = getattr(self.repository, "discovery_inventory", None)
        group_kwargs = {
            "profile_payloads": profile_payloads,
            "wave_store": wave_store if bounded else None,
            "reusable_keys": reusable_keys,
            "fresh_candidate_ids": fresh_candidate_ids,
            "fresh_reuse_ttl": fresh_reuse_ttl,
            "fresh_now": fresh_now,
        }
        if preload is None:
            yield from self._iter_fetched_group(classifications, fetched, **group_kwargs)
            return
        # Hints cover only the declared season. Discovery still validates each payload.
        group: list[ScopeClassification] = []
        scopes: list[tuple[int, str]] = []
        for item in classifications:
            group.append(item)
            cid = item.competition.competition_id
            if cid in fresh_candidate_ids:
                value = None
            else:
                key = str(cid)
                reused = bounded and key in reusable_keys
                value = (
                    wave_store.load(profile_payloads.fetches.offset(key))
                    if reused
                    else fetched.get(key)
                )
            if (
                isinstance(value, FetchResult)
                and value.ok
                and isinstance(value.data, Mapping)
            ):
                details = value.data.get("details")
                season = details.get("selectedSeason") if isinstance(details, Mapping) else None
                if (type(season) is int or (isinstance(season, str) and season)) and (
                    self._seasons_datasets_will_be_written(cid, value)
                ):
                    scopes.append((cid, str(season)))
            if len(scopes) >= DISCOVERY_INVENTORY_SCOPES:
                with preload(scopes):
                    yield from self._iter_fetched_group(group, fetched, **group_kwargs)
                group = []
                scopes = []
        if group:
            # The tail pays a grouped read only when it can share one.
            if len(scopes) >= 2:
                with preload(scopes):
                    yield from self._iter_fetched_group(group, fetched, **group_kwargs)
            else:
                yield from self._iter_fetched_group(group, fetched, **group_kwargs)

    def _iter_fetched_group(
        self,
        classifications: Sequence[ScopeClassification],
        fetched: Mapping[str, FetchResult | Exception],
        *,
        profile_payloads: Mapping[int, Mapping[str, Any]] | None,
        wave_store: WaveStore | None,
        reusable_keys: set[str],
        fresh_candidate_ids: set[int] | frozenset[int] = frozenset(),
        fresh_reuse_ttl: Optional[timedelta] = None,
        fresh_now: Optional[datetime] = None,
    ) -> Iterator[CompetitionDiscoveryResult]:
        """Yield one discovery per classification; shared by plain and grouped callers."""


        bounded = wave_store is not None
        reused_fresh: dict[int, Optional[CompetitionDiscoveryResult]] = {}
        if fresh_reuse_ttl is not None and fresh_now is not None:
            fresh_items = [
                item
                for item in classifications
                if item.decision == ScopeDecision.INCLUDED
                and item.competition.competition_id in fresh_candidate_ids
            ]
            if len(fresh_items) > 1:
                workers = min(max(self.max_workers, 8), len(fresh_items))
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = {
                        pool.submit(
                            self._try_reuse_fresh_competition,
                            item,
                            fresh_reuse_ttl=fresh_reuse_ttl,
                            now=fresh_now,
                        ): item.competition.competition_id
                        for item in fresh_items
                    }
                    for future in as_completed(futures):
                        cid = futures[future]
                        try:
                            reused_fresh[cid] = future.result()
                        except Exception:
                            reused_fresh[cid] = None
            elif len(fresh_items) == 1:
                item = fresh_items[0]
                reused_fresh[item.competition.competition_id] = (
                    self._try_reuse_fresh_competition(
                        item, fresh_reuse_ttl=fresh_reuse_ttl, now=fresh_now
                    )
                )
        for item in classifications:
            if item.decision != ScopeDecision.INCLUDED:
                operation = OperationResult(
                    "competition_seasons",
                    attempted=1,
                    skipped=1,
                    review_required=(
                        1
                        if item.decision == ScopeDecision.REVIEW_REQUIRED
                        else 0
                    ),
                    metadata={
                        "competition_id": item.competition.competition_id,
                        "scope_decision": item.decision.value,
                    },
                )
                yield CompetitionDiscoveryResult(item.competition, item, operation)
                continue
            competition_id = item.competition.competition_id
            if (
                competition_id in fresh_candidate_ids
                and fresh_reuse_ttl is not None
                and fresh_now is not None
            ):
                reused_result = reused_fresh.get(competition_id)
                if reused_result is not None:
                    yield reused_result
                    continue
                yield self.discover_competition(item)
                continue
            key = str(competition_id)
            reused = bounded and key in reusable_keys
            if reused:
                # Load only the one catalog root about to be used.
                value = wave_store.load(profile_payloads.fetches.offset(key))
            else:
                value = fetched.get(key)
            if isinstance(value, FetchResult):
                if reused:
                    # _revalidate_included_profile skips only when the slot
                    # holds this exact fetch object; install just this one.
                    self._catalog_profile_fetches[competition_id] = value
                if bounded:
                    try:
                        yield self.discover_competition(item, prefetched=value)
                    finally:
                        # Drop our slot plus any evidence the call inserted.
                        self._catalog_profile_fetches.pop(competition_id, None)
                else:
                    yield self.discover_competition(item, prefetched=value)
                continue
            failed_fetch = self._failed_profile_fetch(
                competition_id,
                (
                    value
                    if isinstance(value, BaseException)
                    else RuntimeError("profile fetch returned no result")
                ),
                utc_now(),
            )
            if bounded:
                try:
                    yield self.discover_competition(item, prefetched=failed_fetch)
                finally:
                    self._catalog_profile_fetches.pop(competition_id, None)
            else:
                yield self.discover_competition(item, prefetched=failed_fetch)

    def _seasons_datasets_will_be_written(
        self, competition_id: int, value: FetchResult
    ) -> bool:
        """Would discover_competition actually write season datasets here?

        A 304/byte-identical root re-validates the payload but the repository
        skips its physical datasets once the exact deterministic season batch
        is already published.  Keying on ``("competition_seasons", cid)``
        keeps this check consistent with ``_commit_for_fetch`` even after
        ``_revalidate_included_profile`` commits a ``competition_profile``
        observation under the same ``/leagues?id=`` target_key (#2126).
        """

        if (
            not getattr(self.repository, "manifest_index_loaded", False)
            or value.content_hash is None
        ):
            return True
        expected_batch_id = deterministic_target_batch_id(
            value.target_key,
            value.content_hash,
            PARSER_VERSION,
            f"seasons-parser:{SEASONS_PARSER_VERSION}",
        )
        previous = self.repository.latest_entity_success(
            "competition_seasons", competition_id
        )
        return not (previous and previous.get("batch_id") == expected_batch_id)

    def sync_season(
        self,
        competition_id: int,
        source_season_key: str,
        *,
        prefetched: Optional[FetchResult] = None,
        revalidate_unavailable: bool = False,
    ) -> tuple[OperationResult, Optional[SeasonBundle]]:
        """Fetch, parse and persist one season family."""

        return self._season_bundle(
            competition_id,
            source_season_key,
            prefetched=prefetched,
            persist=True,
            revalidate_unavailable=revalidate_unavailable,
        )

    def read_season_dependency(
        self,
        competition_id: int,
        source_season_key: str,
        *,
        prefetched: Optional[FetchResult] = None,
        revalidate_unavailable: bool = False,
    ) -> tuple[OperationResult, Optional[SeasonBundle]]:
        """Parse a bundle for child families without reopening season debt."""

        return self._season_bundle(
            competition_id,
            source_season_key,
            prefetched=prefetched,
            persist=False,
            revalidate_unavailable=revalidate_unavailable,
        )

    def _season_bundle(
        self,
        competition_id: int,
        source_season_key: str,
        *,
        prefetched: Optional[FetchResult],
        persist: bool,
        revalidate_unavailable: bool = False,
        revalidate_from: Optional[str] = None,
    ) -> tuple[OperationResult, Optional[SeasonBundle]]:
        result = OperationResult(
            "season_bundle" if persist else "season_bundle_dependency",
            attempted=1,
            metadata={
                "competition_id": int(competition_id),
                "source_season_key": source_season_key,
                "persisted": persist,
            },
        )
        exact = canonicalize_target(
            "leagues",
            {"id": int(competition_id), "season": source_season_key},
        )
        prefetched_source_url: Optional[str] = None
        replay_existing = False
        try:
            previous = self.repository.latest_success(exact.target_key)
            if prefetched is None:
                replay_existing = previous is not None and self.mode == RunMode.BACKFILL and not revalidate_from
                if previous is not None and (replay_existing or self.mode == RunMode.REPLAY):
                    fetch = self.transport.replay_target_key(exact.target_key, observation=previous)
                    self._account(fetch)
                else:
                    fetch = self._fetch(exact.canonical_url)
                if replay_existing and not fetch.ok:
                    result.metadata["raw_replay_fallback"] = {
                        "outcome": fetch.status,
                        "error": fetch.error,
                    }
                    fetch = self._fetch(exact.canonical_url)
                    replay_existing = False
            else:
                # Discovery fetched the selected season through ``?id=``.  It
                # is byte-equivalent and saves a request, but the logical
                # season commit must still use the exact ``id+season`` target.
                # Otherwise a future selected-season change would make the
                # latest-target view hide the previous season's matches.
                prefetched_source_url = prefetched.url
                fetch = replace(
                    prefetched,
                    target_key=exact.target_key,
                    url=exact.canonical_url,
                    attempts=0,
                    retries=0,
                    cache_hit=True,
                    encoded_bytes=0,
                    direct_bytes=0,
                    proxy_bytes=0,
                )
        except Exception as exc:
            result.record_exception(f"season fetch: {type(exc).__name__}: {exc}", exc)
            return result, None
        if revalidate_from:
            result.metadata["calendar_revalidation"] = {
                "previous_content_hash": revalidate_from, "http_status": fetch.http_status,
                "stale": fetch.stale, "outcome": fetch.status,
            }
            if fetch.stale:
                result.retryable.append("calendar revalidation returned stale raw")
                return result, None
        if not fetch.ok:
            if persist and not revalidate_from:
                self._commit_for_fetch(
                    fetch,
                    target_type="league_season",
                    competition_id=competition_id,
                    source_season_key=source_season_key,
                )
            self._record_season_fetch_failure(result, fetch)
            return result, None

        try:
            scope = ScopeRef(int(competition_id), str(source_season_key))
            if replay_existing and fetch.ok:
                try:
                    validate_selected_season(fetch.data, str(source_season_key))
                except SelectedSeasonMismatch as exc:
                    result.metadata["raw_replay_fallback"] = {"error": str(exc)}
                    replay_existing = False
                    fetch = self._fetch(exact.canonical_url)
                    if not fetch.ok:
                        self._record_season_fetch_failure(result, fetch)
                        return result, None
            try:
                bundle = parse_season_bundle(
                    fetch.data,
                    scope,
                    include_json_paths=self._should_collect_field_inventory(
                        fetch.target_key
                    ),
                )
            except CalendarMissingError:
                if self.mode == RunMode.REPLAY or not _is_calendar_unavailable_stub(fetch.data):
                    raise
                _, unknown = self._collect_inventory(
                    "league_season",
                    fetch.data,
                    target_key=fetch.target_key,
                )
                if unknown:
                    raise CatalogShapeError(f"unclassified calendar JSON paths: {list(unknown)}")
                try:
                    known_matches = self.repository.has_committed_matches(competition_id, source_season_key)
                except Exception as exc:
                    result.record_exception("calendar history lookup failed", exc)
                    return result, None
                if known_matches:
                    raise
                evidence = {
                    "reason": "source_calendar_unavailable",
                    "url": fetch.url,
                    "target_key": fetch.target_key,
                    "content_hash": fetch.content_hash,
                    "raw_uri": fetch.raw_uri,
                    "fetched_at": fetch.fetched_at,
                    "http_status": fetch.http_status,
                    "cache_hit": fetch.cache_hit,
                    "stale": fetch.stale,
                }
                if revalidate_unavailable and replay_existing and fetch.content_hash:
                    # Only an admitted, due retry may revalidate this archived stub.
                    checked, recovered = self._season_bundle(
                        competition_id, source_season_key, prefetched=None, persist=True,
                        revalidate_from=fetch.content_hash,
                    )
                    revalidation = checked.metadata.get("calendar_revalidation", {})
                    if checked.retryable and (
                        revalidation.get("stale")
                        or revalidation.get("outcome") in {FetchOutcome.RETRYABLE_FAILURE.value, FetchOutcome.NOT_AVAILABLE.value}
                    ):
                        # A failed request leaves the last calendar evidence and
                        # its retry schedule intact. Keep the new outcome separate.
                        checked.metadata.setdefault("calendar_unavailability", evidence)
                    return checked, recovered
                reason = f"source_calendar_unavailable: {competition_id}={source_season_key}; source publishes season metadata only"
                result.retryable.append(reason)
                result.metadata["calendar_available"] = False
                result.metadata["calendar_unavailability"] = evidence
                if persist:
                    self._commit_for_fetch(
                        fetch,
                        target_type="league_season",
                        status=ManifestStatus.RETRYABLE_FAILURE,
                        competition_id=competition_id,
                        source_season_key=source_season_key,
                        error_code="source_calendar_unavailable",
                        error=reason,
                        capabilities={"calendar_available": False},
                    )
                return result, None
            if not bundle.matches:
                try:
                    known_matches = self.repository.has_committed_matches(
                        competition_id, source_season_key
                    )
                except Exception as exc:
                    # Storage unavailability cannot validate an empty calendar
                    # and is not evidence of source schema drift.
                    result.record_exception("calendar history lookup failed", exc)
                    return result, None
                if known_matches:
                    raise CatalogShapeError(
                        "empty calendar would replace previously committed matches"
                    )
            blocking = [
                issue for issue in bundle.issues if issue.code in _BLOCKING_PARSE_ISSUES
            ]
            inventory, unknown = self._collect_inventory(
                "league_season",
                fetch.data,
                target_key=fetch.target_key,
                precomputed_paths=bundle.json_paths or None,
                competition_id=competition_id,
                source_season_key=source_season_key,
            )
            if blocking or unknown:
                reasons = [
                    f"{issue.code}@{issue.path}: {issue.message}" for issue in blocking
                ] + [f"unknown_path:{path}" for path in unknown]
                raise CatalogShapeError("; ".join(reasons))

            if prefetched_source_url is not None:
                alias_cached = getattr(self.transport, "alias_cached_json", None)
                if alias_cached is not None:
                    try:
                        alias_cached(prefetched_source_url, exact.canonical_url, observation=prefetched)
                    except Exception as exc:
                        raise CatalogShapeError(
                            "selected-season raw alias failed: "
                            f"{type(exc).__name__}: {exc}"
                        ) from exc

            category_rows = [
                {
                    "competition_id": str(competition_id),
                    "source_season_key": source_season_key,
                    **asdict(descriptor),
                }
                for descriptor in (
                    *bundle.player_categories,
                    *bundle.team_categories,
                )
            ]
            datasets = [
                TableRows("fotmob_season_stages", bundle.stages, "season_stages"),
                TableRows("fotmob_matches", bundle.matches, "matches"),
                TableRows("fotmob_standings", bundle.standings, "standings"),
                TableRows(
                    "fotmob_leaderboard_categories",
                    category_rows,
                    "leaderboard_categories",
                ),
                TableRows(
                    "fotmob_playoff_brackets",
                    bundle.playoffs,
                    "playoff_brackets",
                    partition_cols=("competition_id", "source_season_key"),
                ),
                TableRows(
                    "fotmob_season_teams",
                    bundle.teams,
                    "season_teams",
                    partition_cols=("competition_id", "source_season_key"),
                ),
                TableRows(
                    "fotmob_field_inventory",
                    inventory,
                    "field_inventory",
                    partition_cols=("target_type",),
                ),
            ]
            paths = []
            # A campaign that covered an absent calendar could not cover
            # matches that appeared later. Carry the proof through restarts
            # and byte-identical season writes, without changing batch identity.
            old_capabilities = (previous or {}).get("capabilities_json") or {}
            if isinstance(old_capabilities, str):
                old_capabilities = json.loads(old_capabilities)
            recovered_from = revalidate_from or old_capabilities.get("calendar_recovered_from")
            capabilities = dict(bundle.capabilities)
            if recovered_from:
                capabilities["calendar_recovered_from"] = recovered_from
                result.metadata["calendar_recovered_from"] = recovered_from
            if persist:
                paths = self._commit_for_fetch(
                    fetch,
                    target_type="league_season",
                    competition_id=competition_id,
                    source_season_key=source_season_key,
                    datasets=datasets,
                    expected_counts={
                        "matches": int(bundle.capabilities.get("match_count", 0)),
                        "standings": int(bundle.capabilities.get("standing_count", 0)),
                        "playoff_brackets": int(
                            bundle.capabilities.get("playoff_matchup_count", 0)
                        ),
                        "season_teams": int(bundle.capabilities.get("team_count", 0)),
                        "leaderboard_categories": (
                            int(bundle.capabilities.get("player_category_count", 0))
                            + int(bundle.capabilities.get("team_category_count", 0))
                        ),
                    },
                    capabilities=capabilities,
                    unknown_paths=unknown,
                )
            result.tables.extend(paths)
            result.succeeded = 1
            result.counts.update(
                {
                    "matches": len(bundle.matches),
                    "standings": len(bundle.standings),
                    "stages": len(bundle.stages),
                    "playoffs": len(bundle.playoffs),
                    "teams": len(bundle.teams),
                    "player_categories": len(bundle.player_categories),
                    "team_categories": len(bundle.team_categories),
                    "leaderboard_categories": len(category_rows),
                    "json_paths": len(bundle.json_paths),
                    "parse_issues": len(bundle.issues),
                }
            )
            return result, bundle
        except (
            CatalogShapeError,
            SelectedSeasonMismatch,
            TypeError,
            ValueError,
        ) as exc:
            result.errors.append(f"season parse: {type(exc).__name__}: {exc}")
            if persist:
                self._commit_for_fetch(
                    fetch,
                    target_type="league_season",
                    status=_failure_status(exc),
                    competition_id=competition_id,
                    source_season_key=source_season_key,
                    error_code=type(exc).__name__,
                    error=str(exc),
                )
            return result, None

    def sync_leaderboards(self, bundle: SeasonBundle) -> OperationResult:
        result = OperationResult(
            "leaderboards",
            metadata={
                "competition_id": bundle.scope.competition_id,
                "source_season_key": bundle.scope.source_season_key,
            },
        )
        descriptors = (*bundle.player_categories, *bundle.team_categories)
        result.attempted = len(descriptors)
        # Manifest replacement uses the advertised category name so a rotated
        # or removed fetchAllUrl remains the same logical snapshot across v1
        # and v2. That identity is safe only when it is present and unique
        # across the combined player/team descriptor set; refuse ambiguous
        # source metadata before publishing any partial replacements.
        category_owners: dict[str, tuple[int, str]] = {}
        identity_errors: list[tuple[int, Any, str]] = []
        for index, descriptor in enumerate(descriptors):
            name = descriptor.name
            normalized_name = name.strip() if isinstance(name, str) else ""
            if not normalized_name:
                identity_errors.append(
                    (index, descriptor, "leaderboard category name is missing")
                )
                continue
            previous = category_owners.get(normalized_name)
            if previous is not None:
                identity_errors.append(
                    (
                        index,
                        descriptor,
                        "duplicate leaderboard category name "
                        f"{normalized_name!r}; first advertised as "
                        f"{previous[1]} at index {previous[0]}",
                    )
                )
                continue
            category_owners[normalized_name] = (index, descriptor.participant_type)
        if identity_errors:
            for index, descriptor, error in identity_errors:
                target_key = hashlib.sha256(
                    (
                        f"leaderboard-identity:{bundle.scope.identity}:"
                        f"{descriptor.participant_type}:{index}:"
                        f"{descriptor.name!r}"
                    ).encode("utf-8")
                ).hexdigest()
                self.repository.record(
                    TargetCommit(
                        run_id=self.run_id,
                        target_type="leaderboard",
                        target_key=target_key,
                        competition_id=str(bundle.scope.competition_id),
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=descriptor.name,
                        status=ManifestStatus.SCHEMA_DRIFT,
                        error_code="ambiguous_leaderboard_identity",
                        error=error,
                    )
                )
                result.errors.append(error)
            return result
        seen_urls: set[tuple[str, str]] = set()
        for index, descriptor in enumerate(descriptors):
            key = (
                descriptor.participant_type,
                descriptor.fetch_all_url or f"missing:{index}",
            )
            if key in seen_urls:
                result.skipped += 1
                continue
            seen_urls.add(key)
            if not descriptor.fetch_all_url:
                target_key = hashlib.sha256(
                    (
                        f"leaderboard:{bundle.scope.identity}:"
                        f"{descriptor.participant_type}:{descriptor.name}:{index}"
                    ).encode("utf-8")
                ).hexdigest()
                self.repository.record(
                    TargetCommit(
                        run_id=self.run_id,
                        target_type="leaderboard",
                        target_key=target_key,
                        competition_id=str(bundle.scope.competition_id),
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=descriptor.name,
                        status=ManifestStatus.NOT_AVAILABLE,
                        error_code="missing_fetch_all_url",
                        error="advertised leaderboard has no fetchAllUrl",
                    )
                )
                result.not_available += 1
                result.metadata["intentional_not_available"] = (
                    int(result.metadata.get("intentional_not_available", 0)) + 1
                )
                continue
            manifest_target = canonicalize_target(descriptor.fetch_all_url)
            if self.mode != RunMode.REPLAY:
                # Ключ — target_key, а НЕ entity_id: у лидербордов имя категории
                # повторяется у разных турниров (72 имени на 9146 URL), и порог
                # по entity_id закрыл бы чужие цели.
                previous = self.repository.latest_success(manifest_target.target_key)
                validated_at = _validated_at(previous)
                if (
                    previous is not None
                    and previous.get("parser_version") == PARSER_VERSION
                    and validated_at is not None
                    and utc_now() - validated_at < LEADERBOARD_REFRESH_AFTER
                ):
                    result.skipped += 1
                    continue
            try:
                fetch = self._fetch(manifest_target.canonical_url)
            except Exception as exc:
                result.record_exception(
                    f"{descriptor.participant_type}/{descriptor.name}: {exc}", exc
                )
                continue
            if not fetch.ok:
                self._commit_for_fetch(
                    fetch,
                    target_type="leaderboard",
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=descriptor.name,
                )
                self._record_failure(result, fetch.url, fetch)
                continue
            try:
                if (
                    self._can_fast_path_not_modified(
                        fetch, target_type="leaderboard"
                    )
                    is not None
                ):
                    paths = self._commit_for_fetch(
                        fetch,
                        target_type="leaderboard",
                        competition_id=bundle.scope.competition_id,
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=descriptor.name,
                        datasets=(),
                    )
                    result.tables.extend(paths)
                    result.succeeded += 1
                    continue
                rows = parse_leaderboards(
                    fetch.data,
                    participant_type=descriptor.participant_type,
                    descriptor=descriptor,
                    scope=bundle.scope,
                )
                raw_top_lists = fetch.data.get("TopLists")
                if not isinstance(raw_top_lists, list):
                    raw_top_lists = (fetch.data.get("data") or {}).get("TopLists") or []
                expected_rows = sum(
                    len(top.get("StatList") or top.get("statList") or [])
                    for top in raw_top_lists
                    if isinstance(top, Mapping)
                )
                if len(rows) != expected_rows:
                    raise CatalogShapeError(
                        "leaderboard row completeness mismatch: "
                        f"parsed={len(rows)} expected={expected_rows}"
                    )
                inventory, unknown = self._collect_inventory(
                    "leaderboard",
                    fetch.data,
                    target_key=fetch.target_key,
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                )
                if unknown:
                    raise CatalogShapeError(
                        f"unclassified leaderboard JSON paths: {list(unknown)}"
                    )
                lb_datasets = [
                    TableRows("fotmob_leaderboards", rows, "leaderboards"),
                ]
                if inventory:
                    lb_datasets.append(
                        TableRows(
                            "fotmob_field_inventory",
                            inventory,
                            "field_inventory",
                            partition_cols=("target_type",),
                        )
                    )
                paths = self._commit_for_fetch(
                    fetch,
                    target_type="leaderboard",
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=descriptor.name,
                    datasets=lb_datasets,
                    expected_counts={"leaderboards": expected_rows},
                    capabilities={"top_lists": len(fetch.data.get("TopLists") or [])},
                    unknown_paths=unknown,
                )
                result.tables.extend(paths)
                result.succeeded += 1
                result.counts["rows"] = result.counts.get("rows", 0) + len(rows)
            except Exception as exc:
                result.record_exception(
                    f"{descriptor.participant_type}/{descriptor.name} parse: "
                    f"{type(exc).__name__}: {exc}", exc
                )
                self._commit_for_fetch(
                    fetch,
                    target_type="leaderboard",
                    status=_failure_status(exc),
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=descriptor.name,
                    error_code=type(exc).__name__,
                    error=str(exc),
                )
        return result

    def sync_transfers(
        self,
        competition_id: int,
        *,
        max_pages: int = 250,
        recent_only: bool = False,
        resume_since: Optional[datetime] = None,
    ) -> OperationResult:
        """Fetch or resume one league-filtered global transfer stream.

        ``max_pages`` bounds network pages, not zero-cost raw replays. A
        resumed backfill reconstructs every contiguous committed page from raw
        and spends its remaining budget on the first missing page. Page one is
        revalidated when the bound has room for both the anchor and progress;
        a one-page bound uses the last validated anchor so it cannot starve the
        continuation forever.
        """

        stream_window = "1year" if recent_only else "all"
        stream_key = f"{int(competition_id)}|window={stream_window}"
        result = OperationResult(
            "transfer_events",
            metadata={
                "competition_id": int(competition_id),
                "stream_key": stream_key,
                "window": stream_window,
            },
        )
        if max_pages < 1:
            raise ValueError("max_pages must be positive")
        unique_ids: set[str] = set()
        expected_hits: Optional[int] = None
        fallback_year = datetime.now(timezone.utc).year
        page_one_changed = False
        resumed_pages = 0
        network_pages = 0
        stream_exhausted = False
        page = 1
        resume_allowed = self.mode == RunMode.BACKFILL or resume_since is not None
        anchor_hash = None

        def checkpoint(target_key: str, *, anchor: Optional[str] = None):
            if not resume_allowed:
                return None
            previous = self.repository.latest_success(target_key)
            if previous is not None:
                capabilities = previous.get("capabilities_json") or {}
                if isinstance(capabilities, str):
                    capabilities = json.loads(capabilities)
                if capabilities.get("page_row_policy") != TRANSFER_PAGE_ROW_POLICY:
                    return None
            if previous is None or resume_since is None:
                return previous
            # completed_at dates the manifest, not validation by the source.
            # replay_json clears the transport's stale flag, so reject an
            # old fallback before it can become a trusted same-day checkpoint.
            if previous.get("stale"):
                return None
            observed = _validated_at(previous)
            if isinstance(observed, str):
                observed = datetime.fromisoformat(observed.replace("Z", "+00:00"))
            if not isinstance(observed, datetime):
                return None
            if observed.tzinfo is not None:
                observed = observed.astimezone(timezone.utc).replace(tzinfo=None)
            cutoff = resume_since
            if cutoff.tzinfo is not None:
                cutoff = cutoff.astimezone(timezone.utc).replace(tzinfo=None)
            if observed < cutoff:
                return None
            if anchor is not None:
                capabilities = previous.get("capabilities_json") or {}
                if isinstance(capabilities, str):
                    capabilities = json.loads(capabilities)
                if capabilities.get("resume_anchor_hash") != anchor:
                    return None
            return previous

        page_one_params: dict[str, Any] = {
            "leagueIds": str(int(competition_id)),
            "page": 1,
        }
        if recent_only:
            page_one_params["last"] = "1year"
        page_one_target = canonicalize_target("transfers", page_one_params)
        page_one_previous = checkpoint(page_one_target.target_key)
        skip_anchor_revalidation = page_one_previous is not None and max_pages == 1

        while True:
            try:
                self._raise_if_cancelled()
            except RuntimeError as exc:
                result.retryable.append(str(exc))
                if str(exc) == "FotMob ingestion deadline reached":
                    result.metadata["deferred_reason"] = "deadline"
                break
            params: dict[str, Any] = {
                "leagueIds": str(int(competition_id)),
                "page": page,
            }
            if recent_only:
                params["last"] = "1year"
            target = canonicalize_target("transfers", params)
            previous = checkpoint(
                target.target_key, anchor=anchor_hash if page > 1 else None
            )
            replay_page = bool(
                previous is not None
                and not page_one_changed
                and (page > 1 or skip_anchor_revalidation)
            )
            if not replay_page and network_pages >= max_pages:
                if resume_since is not None:
                    result.metadata["deferred_reason"] = "budget"
                break
            result.attempted += 1
            try:
                fetch = self._fetch(
                    target.canonical_url,
                    replay=replay_page,
                )
                if replay_page and not fetch.ok:
                    if network_pages >= max_pages:
                        result.retryable.append(
                            f"transfers page {page}: raw checkpoint unavailable "
                            "and network-page bound is exhausted"
                        )
                        break
                    fetch = self._fetch(target.canonical_url)
                    replay_page = False
                    network_pages += 1
                elif not replay_page:
                    network_pages += 1
            except Exception as exc:
                if str(exc) == "FotMob ingestion deadline reached":
                    result.retryable.append(str(exc))
                    result.metadata["deferred_reason"] = "deadline"
                else:
                    result.errors.append(f"transfers page {page}: {exc}")
                break
            if resume_since is not None and (
                fetch.stale or fetch.outcome == FetchOutcome.STALE_REPLAY
            ):
                self._commit_for_fetch(
                    fetch,
                    target_type="transfers_page",
                    competition_id=competition_id,
                    entity_id=f"{stream_window}:{page}",
                    status=ManifestStatus.RETRYABLE_FAILURE,
                    error_code="stale_transfer_replay",
                    error=fetch.error or "transfer page source validation failed",
                )
                result.retryable.append(
                    f"transfers page {page}: stale source fallback is not fresh evidence"
                )
                result.metadata["stale_replay_rejected"] = True
                break
            if replay_page:
                resumed_pages += 1
            if page == 1:
                anchor_hash = fetch.content_hash
            if page == 1 and page_one_previous is not None and not replay_page:
                page_one_changed = (
                    page_one_previous.get("content_hash") != fetch.content_hash
                )
                if page_one_changed:
                    # Later raw pages belong to a shifted pagination anchor.
                    resume_allowed = False
            if not fetch.ok:
                self._commit_for_fetch(
                    fetch,
                    target_type="transfers_page",
                    competition_id=competition_id,
                    entity_id=f"{stream_window}:{page}",
                )
                self._record_failure(result, fetch.url, fetch)
                break
            payload = fetch.data
            try:
                if expected_hits is None:
                    raw_hits = payload.get("hits")
                    expected_hits = int(raw_hits) if raw_hits is not None else None
                rows = list(parse_transfers(payload))
                # Persist a full page snapshot. Deduplication across pages is
                # only for stream coverage; otherwise an unchanged raw/parser
                # batch can contain 49 or 50 rows as the preceding page shifts.
                unique_ids.update(row["transfer_event_id"] for row in rows)
                for row in rows:
                    row["competition_id"] = str(competition_id)
                    row["event_year"] = _event_year(
                        row.get("transfer_date"), fallback_year
                    )
                inventory, unknown = self._collect_inventory(
                    "transfers",
                    payload,
                    target_key=fetch.target_key,
                    competition_id=competition_id,
                )
                if unknown:
                    raise CatalogShapeError(
                        f"unclassified transfer JSON paths: {list(unknown)}"
                    )
                if not replay_page:
                    transfer_datasets = [
                        TableRows(
                            "fotmob_transfer_events",
                            rows,
                            "transfer_events",
                        ),
                    ]
                    if inventory:
                        transfer_datasets.append(
                            TableRows(
                                "fotmob_field_inventory",
                                inventory,
                                "field_inventory",
                                partition_cols=("target_type",),
                            )
                        )
                    paths = self._commit_for_fetch(
                        fetch,
                        target_type="transfers_page",
                        competition_id=competition_id,
                        entity_id=f"{stream_window}:{page}",
                        observation_id=TRANSFER_PAGE_ROW_POLICY,
                        datasets=transfer_datasets,
                        expected_counts={"transfer_events": len(rows)},
                        capabilities={
                            "page_row_policy": TRANSFER_PAGE_ROW_POLICY,
                            "stream_key": stream_key,
                            "stream_window": stream_window,
                            "source_hits": expected_hits,
                            "source_page": page,
                            "source_page_rows": len(rows),
                            "unique_seen": len(unique_ids),
                            "page_identity_hash": _content_hash(
                                row["transfer_event_id"] for row in rows
                            ),
                            **(
                                {"resume_anchor_hash": anchor_hash}
                                if resume_since is not None
                                else {}
                            ),
                        },
                        unknown_paths=unknown,
                    )
                    result.tables.extend(paths)
                result.succeeded += 1
                result.counts["events"] = len(unique_ids)
                if expected_hits is not None and len(unique_ids) >= expected_hits:
                    break
                if not rows:
                    stream_exhausted = True
                    break
                page += 1
            except Exception as exc:
                result.errors.append(
                    f"transfers page {page} parse: {type(exc).__name__}: {exc}"
                )
                self._commit_for_fetch(
                    fetch,
                    target_type="transfers_page",
                    status=_failure_status(exc),
                    competition_id=competition_id,
                    entity_id=f"{stream_window}:{page}",
                    error_code=type(exc).__name__,
                    error=str(exc),
                )
                break
        if expected_hits is None:
            result.errors.append(
                "transfer pagination incomplete: source hits is missing"
            )
        elif len(unique_ids) < expected_hits:
            deficit = expected_hits - len(unique_ids)
            tolerance = max(
                TRANSFER_SOURCE_HITS_TOLERANCE,
                int(expected_hits * TRANSFER_SOURCE_HITS_TOLERANCE_RATIO),
            )
            if stream_exhausted and result.ok and deficit <= tolerance:
                # #1074: every page fetched and parsed, the stream ran dry,
                # and the shortfall to the source's own ``hits`` counter is
                # within its known 1-2 event self-disagreement. There is no
                # missing page to fetch — record the deficit, not an error.
                result.metadata["source_hits_deficit"] = deficit
            else:
                result.errors.append(
                    "transfer pagination incomplete: "
                    f"unique={len(unique_ids)} source_hits={expected_hits}"
                )
        result.metadata["source_hits"] = expected_hits
        result.metadata["page_one_changed"] = page_one_changed
        result.metadata["resumed_raw_pages"] = resumed_pages
        result.metadata["network_pages"] = network_pages
        if (
            expected_hits is not None
            and len(unique_ids) < expected_hits
            and "source_hits_deficit" not in result.metadata
        ):
            result.metadata["next_missing_page"] = page
        return result

    @staticmethod
    def _match_payload_row(
        match: Mapping[str, Any], payload: Mapping[str, Any]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        general = payload.get("general")
        _validate_response_id(
            "match", match.get("match_id"),
            general.get("matchId") if isinstance(general, Mapping) else None,
        )
        content = payload.get("content")
        if not isinstance(content, Mapping):
            content = payload
        available = {
            section: _section_content_available(content.get(section))
            for section in MATCH_CONTENT_SECTIONS
        }
        # Only match facts are universally expected for a finished fixture;
        # every other source capability is explicit in the mask rather than
        # silently interpreted as parser failure.
        expected = {"matchFacts": bool(match.get("finished"))}
        missing = [
            section
            for section, required in expected.items()
            if required and not available.get(section, False)
        ]
        row = {
            "competition_id": str(match["competition_id"]),
            "source_season_key": str(match["source_season_key"]),
            "match_id": match.get("match_id"),
            "page_url": match.get("page_url"),
            "utc_time": match.get("utc_time"),
            "home_team_id": match.get("home_team_id"),
            "away_team_id": match.get("away_team_id"),
            "available_sections_json": available,
            "expected_sections_json": expected,
            "missing_expected_sections_json": missing,
            "match_facts_json": content.get("matchFacts"),
            "stats_json": content.get("stats"),
            "player_stats_json": content.get("playerStats"),
            "lineup_json": content.get("lineup"),
            "shotmap_json": content.get("shotmap"),
            "h2h_json": content.get("h2h"),
            "momentum_json": content.get("momentum"),
            "payload_json": payload,
        }
        return row, {
            "available_sections": available,
            "expected_sections": expected,
            "missing_expected_sections": missing,
        }

    def match_refresh_state(self, match: Mapping[str, Any], now: datetime) -> MatchRefresh:
        target = canonicalize_target("matchDetails", {"matchId": str(match.get("match_id"))})
        previous = self.repository.latest_match_source(target.target_key)
        return match_refresh(match, source_observed_at(previous), now)

    def _recover_match_fetch(self, match: Mapping[str, Any]) -> Optional[FetchResult]:
        raw_store = getattr(self.transport, "raw_store", None)
        if raw_store is None:
            return None
        target = canonicalize_target("matchDetails", {"matchId": str(match["match_id"])})
        previous = self.repository.latest_match_source(target.target_key)
        last = source_observed_at(previous)
        try:
            _, record = raw_store.load(target)
        except RawStoreError:
            return None
        observed = match_time(record.validated_at)
        if observed is None or (last is not None and observed <= last):
            return None
        # A raw response can survive a crash before publication. Recover only
        # an open threshold, including after the HTTP cutoff, with no request.
        state = match_refresh(match, last, observed, allow_after_cutoff=True)
        if state.kind not in {"primary", "late"}:
            return None
        latest = self.repository.latest_entity_attempt("match", match["match_id"])
        if (latest and latest.get("content_hash") == record.content_hash
            and (latest.get("status") == ManifestStatus.SCHEMA_DRIFT.value
                 or (latest.get("status") == ManifestStatus.NOT_AVAILABLE.value
                     and latest.get("error_code") == "source_data_not_found"))):
            return None
        fetch = self.transport.replay_json("matchDetails", {"matchId": str(match["match_id"])})
        # The mutable raw manifest may have changed during replay. Never pair
        # another payload or validation with the observation checked above.
        if (fetch.content_hash != record.content_hash
            or fetch.source_observed_at != record.validated_at):
            return None
        return replace(fetch, source_observed_at=record.validated_at)

    def _fetch_match(
        self, match_id: str, *, late: bool, single_attempt: bool,
        cutoff_at: Optional[datetime] = None,
    ) -> FetchResult:
        self._raise_if_cancelled()
        if (getattr(self, "_match_budget_stopped", False)
            or self.ledger.direct_bytes >= self.ledger.budget.max_direct_bytes):
            raise BudgetExceeded("match byte budget exhausted")
        max_attempts = 1 if single_attempt else max(1, int(getattr(self.transport, "max_attempts", 1)))
        if self.ledger.remaining_requests < max_attempts:
            raise BudgetExceeded("remaining request budget cannot cover match retries")
        late_requests = self._late_match_requests + self._late_heatmap_requests
        if late and 9 * (late_requests + max_attempts) > (
            self.ledger.requests - late_requests
        ):
            raise BudgetExceeded("late match quota deferred target")
        before = self.transport.snapshot_stats()

        def before_attempt() -> None:
            self._raise_if_cancelled()
            if cutoff_at is not None and utc_now() >= cutoff_at:
                raise RuntimeError("FotMob match refresh cutoff reached")

        try:
            kwargs = {"max_attempts": 1} if single_attempt else {}
            if cutoff_at is not None:
                kwargs["before_attempt"] = before_attempt
            fetch = self.transport.fetch_json("matchDetails", {"matchId": match_id}, **kwargs)
        except Exception:
            after = self.transport.snapshot_stats()
            attempts = max(0, after.attempts - before.attempts)
            self._late_match_requests += attempts if late else 0
            self.ledger.account_fetch(
                attempts=attempts, direct_bytes=max(0, after.direct_bytes - before.direct_bytes),
                proxy_bytes=max(0, after.proxy_bytes - before.proxy_bytes),
            )
            raise
        self._late_match_requests += fetch.attempts if late else 0
        try:
            self._account(fetch)
        except BudgetExceeded as exc:
            # The raw response already exists. Publish it before returning the
            # budget error; a restart must not discard the final observation.
            self._match_budget_error = str(exc)
            self._match_budget_stopped = True
        return fetch

    def _match_source_gap_proof(
        self, match: Mapping[str, Any], now: datetime,
    ) -> Optional[dict[str, Any]]:
        """Validate committed absence without treating it as a source success.

        Prior-run evidence is reusable only for old matches within the same
        review interval as explicit historical scope gaps. Keep its run identity
        and observation time: a retry is not a new source observation.
        """
        key = str(match["match_id"])
        target = canonicalize_target("matchDetails", {"matchId": key})
        if self.repository.latest_match_source(target.target_key) is not None:
            return None
        manifest = self.repository.latest_entity_attempt("match", key)
        if (
            not manifest
            or manifest.get("status") != ManifestStatus.NOT_AVAILABLE.value
            or manifest.get("error_code") != "source_data_not_found"
            or manifest.get("stale")
            or manifest.get("target_key") != target.target_key
            or not all(manifest.get(field) for field in ("run_id", "raw_uri", "content_hash"))
        ):
            return None
        observed = source_observed_at(manifest)
        if observed is None:
            return None
        if manifest["run_id"] != self.run_id:
            kickoff = match_time(match.get("utc_time"))
            completed = match_time(manifest.get("completed_at"))
            if (
                kickoff is None or kickoff + timedelta(hours=72) > now
                or completed is None
                or not timedelta(0) <= now - completed < SOURCE_GAP_REVIEW_AFTER
            ):
                return None
        return {
            "match_id": key, "target_key": target.target_key,
            "raw_uri": manifest["raw_uri"], "content_hash": manifest["content_hash"],
            "run_id": manifest["run_id"], "reason": "source_data_not_found",
            "observed_at": observed.isoformat(),
        }

    def sync_match_payloads(
        self,
        bundle: SeasonBundle,
        *,
        include_unfinished: bool = False,
        limit: Optional[int] = None,
        phase: Optional[str] = None,
        force_refresh: bool = False,
        reuse_history_source_gaps: bool = False,
    ) -> OperationResult:
        """Fetch each needed match with exactly one ``matchDetails`` request."""

        matches = [
            match
            for match in bundle.matches
            if include_unfinished or bool(match.get("finished"))
        ]
        result = OperationResult(
            "match_payloads",
            attempted=len(matches),
            metadata={
                "competition_id": bundle.scope.competition_id,
                "source_season_key": bundle.scope.source_season_key,
            },
        )
        heatmap_observations = []
        heatmap_deferred = []
        candidates = []
        now = utc_now()
        for match in matches:
            state = self.match_refresh_state(match, now)
            # Recovery precedes quota, deadline and cutoff, and is parsed anew.
            recover = None
            if self.mode != RunMode.REPLAY and not force_refresh:
                recover = self._recover_match_fetch(match)
            if (
                reuse_history_source_gaps and self.mode == RunMode.BACKFILL
                and not force_refresh and recover is None and state.kind == "primary"
                and phase in {None, "primary"}
            ):
                proof = self._match_source_gap_proof(match, now)
                if proof is not None:
                    result.not_available += 1
                    result.metadata["intentional_not_available"] = (
                        int(result.metadata.get("intentional_not_available", 0)) + 1
                    )
                    result.metadata.setdefault("source_gap_matches", []).append(proof)
                    continue
            kind = state.kind
            if self.mode == RunMode.REPLAY or force_refresh:
                kind = "primary"
            if phase is not None and kind != phase and recover is None:
                result.skipped += 1
                continue
            if kind not in {"primary", "late"} and recover is None:
                result.skipped += 1
                continue
            candidates.append((kind, match, recover))
        candidates.sort(key=lambda item: item[0] != "primary")
        selected = candidates if limit is None else candidates[:max(0, int(limit))]
        for kind, match, recovered in selected:
            key = str(match.get("match_id"))
            try:
                if recovered is not None:
                    fetch = recovered
                elif self.mode == RunMode.REPLAY:
                    fetch = self._fetch("matchDetails", {"matchId": key}, replay=True)
                else:
                    if not force_refresh:
                        kind = self.match_refresh_state(match, utc_now()).kind
                        if kind not in {"primary", "late"}:
                            result.skipped += 1
                            continue
                    fetch = self._fetch_match(
                        key, late=kind == "late", single_attempt=force_refresh,
                        cutoff_at=(
                            match_time(match.get("utc_time")) + MATCH_SETTLE_MARGIN + LATE_MATCH_CUTOFF
                            if kind == "late" else None
                        ),
                    )
            except BudgetExceeded as exc:
                result.metadata["deferred_reason"] = str(exc)
                break
            except Exception as exc:
                if str(exc) == "FotMob match refresh cutoff reached":
                    result.skipped += 1
                    continue
                if str(exc) == "FotMob ingestion deadline reached":
                    result.metadata["deferred_reason"] = "deadline"
                    continue
                result.record_exception(f"match {key}: {exc}", exc)
                continue
            if getattr(self, "_match_budget_error", None):
                result.errors.append(self._match_budget_error)
                self._match_budget_error = None
            if not fetch.ok:
                self._commit_for_fetch(
                    fetch,
                    target_type="match",
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=key,
                )
                self._record_failure(result, key, fetch)
                continue
            if _is_source_missing_match_payload(fetch.data, key):
                self._commit_for_fetch(
                    fetch,
                    target_type="match",
                    status=ManifestStatus.NOT_AVAILABLE,
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=key,
                    error_code="source_data_not_found",
                    error=f"matchDetails error payload: {fetch.data.get('message')}",
                )
                result.not_available += 1
                result.metadata["intentional_not_available"] = (
                    int(result.metadata.get("intentional_not_available", 0)) + 1
                )
                # Keep identity-bearing proof, not just a count. Explicit
                # historical scopes may resolve this absence on their first
                # run, but only after the raw-bearing manifest is committed.
                result.metadata.setdefault("source_gap_matches", []).append({
                    "match_id": key,
                    "target_key": fetch.target_key,
                    "raw_uri": fetch.raw_uri,
                    "content_hash": fetch.content_hash,
                    "run_id": self.run_id,
                    "reason": "source_data_not_found",
                    "observed_at": fetch.source_observed_at or fetch.validated_at or fetch.fetched_at,
                })
                continue
            try:
                if (
                    self._can_fast_path_not_modified(
                        fetch, target_type="match"
                    )
                    is not None
                ):
                    paths_written = self._commit_for_fetch(
                        fetch,
                        target_type="match",
                        status=ManifestStatus.NOT_MODIFIED,
                        competition_id=bundle.scope.competition_id,
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=key,
                        datasets=(),
                    )
                    result.tables.extend(paths_written)
                    result.succeeded += 1
                    result.tables.extend(_sync_match_heatmap(
                        self,
                        match,
                        fetch,
                        result,
                        late=kind == "late",
                        single_attempt=force_refresh,
                        cutoff_at=(
                            match_time(match.get("utc_time"))
                            + MATCH_SETTLE_MARGIN + LATE_MATCH_CUTOFF
                            if kind == "late" else None
                        ),
                        observations=heatmap_observations,
                        deferred=heatmap_deferred,
                    ))
                    continue
                try:
                    row, coverage = self._match_payload_row(match, fetch.data)
                except CatalogShapeError as shape_exc:
                    result.record_exception(f"match {key} parse: {shape_exc}", shape_exc)
                    self._commit_for_fetch(
                        fetch, target_type="match", status=ManifestStatus.SCHEMA_DRIFT,
                        competition_id=bundle.scope.competition_id,
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=key, error_code=type(shape_exc).__name__, error=str(shape_exc),
                    )
                    continue
                row["_observed_at"] = match_time(fetch.source_observed_at or fetch.fetched_at)
                inventory, unknown = self._collect_inventory(
                    "match",
                    fetch.data,
                    target_key=fetch.target_key,
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                )
                missing = coverage["missing_expected_sections"]
                status = (
                    ManifestStatus.SCHEMA_DRIFT
                    if missing or unknown
                    else ManifestStatus.SUCCESS
                )
                if missing or unknown:
                    datasets = []
                else:
                    datasets = [
                        TableRows("fotmob_match_payloads", [row], "match_payloads"),
                    ]
                    if inventory:
                        datasets.append(
                            TableRows(
                                "fotmob_field_inventory",
                                inventory,
                                "field_inventory",
                                partition_cols=("target_type",),
                            )
                        )
                # Preserve observed schema evidence even if writing its manifest
                # fails: infrastructure recovery must not mask malformed data.
                if missing or unknown:
                    result.errors.append(
                        f"match {key} incomplete: missing={missing}, "
                        f"unknown_paths={list(unknown)}"
                    )
                paths_written = self._commit_for_fetch(
                    fetch,
                    target_type="match",
                    status=status,
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=key,
                    datasets=datasets,
                    expected_counts={"match_payloads": 1},
                    capabilities=coverage,
                    unknown_paths=unknown,
                    error_code=(
                        "missing_expected_sections"
                        if missing
                        else "unclassified_json_paths"
                        if unknown
                        else None
                    ),
                    error=(
                        f"missing sections: {missing}"
                        if missing
                        else f"unclassified paths: {list(unknown)}"
                        if unknown
                        else None
                    ),
                )
                result.tables.extend(paths_written)
                if not missing and not unknown:
                    result.succeeded += 1
                    result.counts["rows"] = result.counts.get("rows", 0) + 1
                    result.tables.extend(_sync_match_heatmap(
                        self,
                        match,
                        fetch,
                        result,
                        late=kind == "late",
                        single_attempt=force_refresh,
                        cutoff_at=(
                            match_time(match.get("utc_time"))
                            + MATCH_SETTLE_MARGIN + LATE_MATCH_CUTOFF
                            if kind == "late" else None
                        ),
                        observations=heatmap_observations,
                        deferred=heatmap_deferred,
                    ))
            except Exception as exc:
                result.record_exception(f"match {key} parse: {type(exc).__name__}: {exc}", exc)
                self._commit_for_fetch(
                    fetch,
                    target_type="match",
                    status=_failure_status(exc),
                    competition_id=bundle.scope.competition_id,
                    source_season_key=bundle.scope.source_season_key,
                    entity_id=key,
                    error_code=type(exc).__name__,
                    error=str(exc),
                )
        result.metadata["heatmap_report"] = aggregate_heatmap_report(heatmap_observations)
        if heatmap_deferred:
            result.metadata["heatmap_deferred"] = list(dict.fromkeys(heatmap_deferred))
        return result

    def sync_heatmap_backfill(
        self,
        matches: Sequence[Mapping[str, Any]],
        *,
        limit: Optional[int] = None,
        identity_only: bool = False,
        replay_only: bool = False,
        skip_terminal: bool = True,
        record_url_missing: bool = False,
        capture_terminal_outcomes: bool = False,
    ) -> OperationResult:
        """Backfill historical heatmaps or repair identities from saved parent raw."""

        operation = OperationResult(
            "heatmaps",
            attempted=len(matches) if limit is None else min(len(matches), max(0, int(limit))),
            metadata={
                "identity_only": bool(identity_only),
                "replay_only": bool(replay_only),
                "skip_terminal": bool(skip_terminal),
            },
        )
        return _backfill_match_heatmaps(
            self,
            matches,
            operation=operation,
            limit=limit,
            identity_only=identity_only,
            replay_only=replay_only,
            skip_terminal=skip_terminal,
            record_url_missing=record_url_missing,
            capture_terminal_outcomes=capture_terminal_outcomes,
        )

    @staticmethod
    def _team_rows(
        team_id: int,
        payload: Mapping[str, Any],
        observed_at: datetime,
    ) -> tuple[dict[str, Any], list[dict[str, Any]], set[int]]:
        details = payload.get("details")
        _validate_response_id(
            "team", team_id, details.get("id") if isinstance(details, Mapping) else None,
        )
        overview_value = payload.get("overview")
        overview = overview_value if isinstance(overview_value, Mapping) else {}
        venue_root = overview.get("venue") or {}
        venue = venue_root.get("widget") or {}
        # FotMob gives capacity only as a statPairs entry, e.g. ["Capacity", 45360].
        stat_pairs = venue_root.get("statPairs")
        venue_capacity = next(
            (pair[1] for pair in (stat_pairs if isinstance(stat_pairs, list) else [])
             if isinstance(pair, list) and len(pair) == 2 and pair[0] == "Capacity"),
            None,
        )
        # Team details carry only the slug; build the same relative path FotMob
        # uses for teams elsewhere (/teams/<id>/overview/<seopath>).
        seopath = details.get("seopath")
        snapshot_date = observed_at.date().isoformat()
        team_row = {
            "team_id": str(team_id),
            "team_name": details.get("name") or overview.get("name"),
            "country_code": details.get("country") or details.get("countryCode"),
            "page_url": f"/teams/{team_id}/overview/{seopath}" if seopath else None,
            "venue_name": venue.get("name"),
            "venue_city": venue.get("city"),
            # Bronze column is VARCHAR; keep the source number as its text.
            "venue_capacity": None if venue_capacity is None else str(venue_capacity),
            "details_json": details,
            "overview_json": overview_value,
            "history_json": payload.get("history"),
            "snapshot_date": snapshot_date,
            "observed_at": observed_at,
        }
        squad_root = payload.get("squad") or {}
        sections = squad_root.get("squad") or []
        squad_rows: list[dict[str, Any]] = []
        player_ids: set[int] = set()
        for section_index, section in enumerate(sections):
            if not isinstance(section, Mapping):
                continue
            section_title = section.get("title") or section.get("role")
            for member_index, member in enumerate(section.get("members") or []):
                if not isinstance(member, Mapping):
                    raise CatalogShapeError(
                        f"team {team_id} squad member is not an object"
                    )
                member_id = member.get("id")
                if member_id is None:
                    raise CatalogShapeError(
                        f"team {team_id} squad member has no source id"
                    )
                role = str(section_title or "").lower()
                is_coach = "coach" in role or "manager" in role
                if not is_coach:
                    try:
                        player_ids.add(int(member_id))
                    except (TypeError, ValueError):
                        pass
                squad_rows.append(
                    {
                        "team_id": str(team_id),
                        "member_id": str(member_id),
                        "member_type": "coach" if is_coach else "player",
                        "member_name": member.get("name"),
                        "position": member.get("position"),
                        "position_description_json": member.get("positionDescription"),
                        "shirt_number": member.get("shirtNumber"),
                        "date_of_birth": member.get("dateOfBirthUTC")
                        or member.get("dateOfBirth"),
                        "height_cm": member.get("height"),
                        "country_code": member.get("ccode"),
                        "member_json": member,
                        "section": section_title,
                        "section_index": section_index,
                        "member_index": member_index,
                        "snapshot_date": snapshot_date,
                        "observed_at": observed_at,
                    }
                )
        return team_row, squad_rows, player_ids

    def sync_team_snapshots(
        self,
        bundle: SeasonBundle,
        *,
        refresh_after: timedelta = TEAM_REFRESH_AFTER,
        limit: Optional[int] = None,
        allow_advertised_absence: bool = False,
        include_skipped_player_ids: bool = True,
    ) -> tuple[OperationResult, set[int]]:
        teams = list(bundle.teams)
        result = OperationResult(
            "team_snapshots",
            attempted=len(teams),
            metadata={
                "competition_id": bundle.scope.competition_id,
                "source_season_key": bundle.scope.source_season_key,
                "snapshot_semantics": "global_observed_at_not_historical",
            },
        )
        now = utc_now()
        due = []
        player_ids: set[int] = set()
        skipped_team_ids = []
        for team in teams:
            team_id = team.get("team_id")
            previous = self.repository.latest_entity_success("team", team_id)
            validated_at = _validated_at(previous)
            if (
                previous is not None
                and validated_at is not None
                and now - validated_at < refresh_after
                and self.mode != RunMode.REPLAY
            ):
                result.skipped += 1
                skipped_team_ids.append(team_id)
            else:
                due.append(team)
        if skipped_team_ids and include_skipped_player_ids:
            player_ids.update(
                self.repository.current_squad_player_ids_for_teams(skipped_team_ids)
            )
        teams = due
        if limit is not None:
            teams = teams[: max(0, int(limit))]
        requests = [
            (str(team["team_id"]), "teams", {"id": str(team["team_id"])})
            for team in teams
        ]
        fetched = self._fetch_many(requests)
        for key, outcome in fetched.items():
            if isinstance(outcome, Exception):
                result.record_exception(f"team {key}: {outcome}", outcome)
                continue
            fetch = outcome
            # A team the source has no page for is not always a transport
            # absence: /teams answers 200 with a not-found stub for it, and an
            # unfilled future bracket advertises team_id 0 that way every run
            # (#1112).  The stub carries no team, so it is the same absence the
            # branch below resolves -- classifying it here keeps CatalogShapeError
            # strict for JSON shapes that really do carry a team.
            stub_absence = (
                allow_advertised_absence
                and fetch.ok
                and _is_not_found_stub(fetch.data)
            )
            if not fetch.ok or stub_absence:
                if stub_absence or (
                    allow_advertised_absence
                    and fetch.outcome == FetchOutcome.NOT_AVAILABLE
                ):
                    # A season payload can advertise teams whose global /teams
                    # endpoint serves nothing — removed deep-history clubs, but
                    # also live small-cup entrants and bracket placeholders the
                    # source never gave a page (#1070 evidence: 96 such teams
                    # in current seasons, all null bodies). Resolve the proven
                    # absence without publishing a NOT_AVAILABLE tombstone: a
                    # last-good global snapshot may still be serving another
                    # season and must remain visible.
                    self._commit_for_fetch(
                        fetch,
                        target_type="team",
                        status=ManifestStatus.EXCLUDED,
                        competition_id=bundle.scope.competition_id,
                        source_season_key=bundle.scope.source_season_key,
                        entity_id=key,
                        exclusions=(
                            {
                                "reason": "advertised_team_unavailable",
                                "scope": (
                                    f"{bundle.scope.competition_id}="
                                    f"{bundle.scope.source_season_key}"
                                ),
                            },
                        ),
                        error_code="source_team_unavailable",
                        error=(
                            "advertised team has no global source payload"
                        ),
                    )
                    result.not_available += 1
                    result.metadata["intentional_not_available"] = (
                        int(result.metadata.get("intentional_not_available", 0)) + 1
                    )
                else:
                    self._commit_for_fetch(
                        fetch,
                        target_type="team",
                        entity_id=key,
                    )
                    self._record_failure(result, key, fetch)
                continue
            try:
                observed = _aware_datetime(fetch.fetched_at) or utc_now()
                try:
                    team_row, squad_rows, ids = self._team_rows(int(key), fetch.data, observed)
                except CatalogShapeError as shape_exc:
                    result.record_exception(f"team {key} parse: {shape_exc}", shape_exc)
                    self._commit_for_fetch(
                        fetch, target_type="team", status=ManifestStatus.SCHEMA_DRIFT,
                        entity_id=key, error_code=type(shape_exc).__name__, error=str(shape_exc),
                    )
                    continue
                player_ids.update(ids)
                inventory, unknown = self._collect_inventory(
                    "team", fetch.data, target_key=fetch.target_key
                )
                if unknown:
                    raise CatalogShapeError(
                        f"unclassified team JSON paths: {list(unknown)}"
                    )
                team_datasets = [
                    TableRows(
                        "fotmob_team_snapshots", [team_row], "team_snapshots"
                    ),
                    TableRows(
                        "fotmob_squad_snapshots",
                        squad_rows,
                        "squad_snapshots",
                    ),
                ]
                if inventory:
                    team_datasets.append(
                        TableRows(
                            "fotmob_field_inventory",
                            inventory,
                            "field_inventory",
                            partition_cols=("target_type",),
                        )
                    )
                paths = self._commit_for_fetch(
                    fetch,
                    target_type="team",
                    entity_id=key,
                    datasets=team_datasets,
                    expected_counts={
                        "team_snapshots": 1,
                        "squad_snapshots": len(squad_rows),
                    },
                    capabilities={"squad_members": len(squad_rows)},
                    unknown_paths=unknown,
                )
                result.tables.extend(paths)
                result.succeeded += 1
                result.counts["teams"] = result.counts.get("teams", 0) + 1
                result.counts["squad_members"] = result.counts.get(
                    "squad_members", 0
                ) + len(squad_rows)
            except Exception as exc:
                result.record_exception(f"team {key} parse: {type(exc).__name__}: {exc}", exc)
                self._commit_for_fetch(
                    fetch,
                    target_type="team",
                    status=_failure_status(exc),
                    entity_id=key,
                    error_code=type(exc).__name__,
                    error=str(exc),
                )
        return result, player_ids

    def _resolve_next_build_id(self, *, force: bool = False) -> str:
        """Resolve the rotating Next.js build once per snapshot batch."""

        if self._next_build_id and not force:
            return self._next_build_id
        if self.mode == RunMode.REPLAY:
            raise RuntimeError(
                "offline player replay needs an explicit/cached Next build id"
            )
        fetch_document = getattr(self.transport, "fetch_document", None)
        if fetch_document is None:
            raise RuntimeError("transport does not support Next build discovery")
        max_attempts = max(1, int(getattr(self.transport, "max_attempts", 1)))
        with self._budget_lock:
            if self.ledger.remaining_requests < max_attempts:
                raise BudgetExceeded(
                    "remaining request budget cannot cover Next build "
                    f"discovery retries ({self.ledger.remaining_requests}<"
                    f"{max_attempts})"
                )
        fetch = fetch_document("https://www.fotmob.com/")
        self._account(fetch)
        if not fetch.ok or not fetch.body:
            raise RuntimeError(fetch.error or "FotMob homepage is unavailable")
        text = fetch.body.decode("utf-8", errors="replace")
        match = re.search(r'"buildId"\s*:\s*"([^"\\]+)"', text)
        if match is None:
            raise RuntimeError("FotMob homepage does not contain a Next buildId")
        self._next_build_id = match.group(1)
        return self._next_build_id

    @staticmethod
    def _player_snapshot_row(
        player_id: int,
        payload: Mapping[str, Any],
        observed_at: datetime,
    ) -> dict[str, Any]:
        page_props = payload.get("pageProps") or {}
        data = page_props.get("data") if isinstance(page_props, Mapping) else None
        if not isinstance(data, Mapping):
            # Some localized Next routes retain an outer props wrapper.
            props = payload.get("props") or {}
            nested = props.get("pageProps") if isinstance(props, Mapping) else None
            data = nested.get("data") if isinstance(nested, Mapping) else None
        if not isinstance(data, Mapping):
            raise CatalogShapeError("player Next payload lacks pageProps.data")
        source_player_id = data.get("id") if "id" in data else None
        if type(source_player_id) is not int or source_player_id != player_id:
            raise CatalogShapeError(
                "player Next payload id mismatch: "
                f"requested {player_id}, received {source_player_id!r}"
            )
        primary_team = data.get("primaryTeam") or {}
        main_league = data.get("mainLeague") or {}
        position = data.get("positionDescription")
        if isinstance(position, Mapping):
            position_label = (position.get("primaryPosition") or {}).get(
                "label"
            ) or position.get("label")
        else:
            position_label = position
        contract_end = data.get("contractEnd")
        if isinstance(contract_end, Mapping):
            contract_end = contract_end.get("utcTime")
        return {
            "player_id": str(player_id),
            "name": data.get("name"),
            "birth_date": data.get("birthDate"),
            "is_coach": data.get("isCoach"),
            "is_captain": data.get("isCaptain"),
            "gender": data.get("gender"),
            "primary_team_id": primary_team.get("teamId"),
            "primary_team_name": primary_team.get("teamName"),
            "position_description": position_label,
            "main_league_id": main_league.get("leagueId"),
            "main_league_name": main_league.get("leagueName"),
            "contract_end": contract_end,
            "player_information_json": data.get("playerInformation"),
            "injury_information_json": data.get("injuryInformation"),
            "trophies_json": data.get("trophies"),
            "career_history_json": data.get("careerHistory"),
            "stat_seasons_json": data.get("statSeasons"),
            "first_season_stats_json": data.get("firstSeasonStats"),
            "recent_matches_json": data.get("recentMatches"),
            "market_values_json": data.get("marketValues"),
            "traits_json": data.get("traits"),
            "meta_json": data.get("meta"),
            "coach_stats_json": data.get("coachStats"),
            "next_match_json": data.get("nextMatch"),
            "payload_json": data,
            "snapshot_date": observed_at.date().isoformat(),
            "observed_at": observed_at,
        }

    def sync_player_snapshots(
        self,
        player_ids: Iterable[int],
        *,
        build_id: Optional[str] = None,
        refresh_after: Optional[timedelta] = PLAYER_REFRESH_AFTER,
        limit: Optional[int] = None,
        force_refresh: bool = False,
        repair_missing_snapshot: bool = False,
        capture_terminal_outcomes: bool = False,
    ) -> OperationResult:
        """Refresh global player snapshots without season mislabelling.

        In network modes a rotating Next build is resolved once.  If it changes
        between resolution and the batch, all 404s are retried once under one
        newly resolved build rather than downloading the homepage per player.
        Offline replay instead follows each player's exact raw manifest target.
        """

        ids = list(dict.fromkeys(int(value) for value in player_ids))
        result = OperationResult(
            "player_snapshots",
            attempted=len(ids),
            metadata={
                "snapshot_semantics": "global_observed_at_not_historical",
                "player_policy": PLAYER_CARD_POLICY,
            },
        )
        terminal_outcomes: dict[str, str] = {}
        missing_raw_player_ids: set[int] = set()
        if repair_missing_snapshot:
            result.metadata["typed_snapshot_writes"] = 0

        def attach_terminal_outcomes() -> None:
            if capture_terminal_outcomes or self.mode == RunMode.REPLAY:
                result.metadata["terminal_outcomes"] = [
                    {"player_id": int(player_id), "status": status}
                    for player_id, status in sorted(
                        terminal_outcomes.items(), key=lambda item: int(item[0])
                    )
                ]

        now = utc_now()
        due: list[int] = []
        first_collection_due = 0
        for player_id in ids:
            previous = self.repository.latest_entity_success("player", player_id)
            fetched_at = _validated_at(previous)
            confirmed = previous is not None and fetched_at is not None
            within_policy = (
                refresh_after is None or now - fetched_at < refresh_after
            ) if fetched_at is not None else False
            if (
                confirmed
                and within_policy
                and self.mode != RunMode.REPLAY
                and not force_refresh
            ):
                result.skipped += 1
                terminal_outcomes[str(player_id)] = "skipped"
            else:
                due.append(player_id)
                if previous is None:
                    first_collection_due += 1
        due_before_limit = len(due)
        deferred: list[int] = []
        if limit is not None:
            requested_limit = max(0, int(limit))
            deferred = due[requested_limit:]
            due = due[:requested_limit]
        result.metadata["due_before_limit"] = due_before_limit
        result.metadata["deferred_by_limit"] = due_before_limit - len(due)
        result.metadata["first_collection_due"] = first_collection_due
        result.metadata["skipped_by_policy"] = result.skipped
        for player_id in deferred:
            terminal_outcomes[str(player_id)] = "deferred"
        if not due:
            attach_terminal_outcomes()
            return result

        deadline = getattr(self, "deadline_at", None)
        if isinstance(deadline, datetime) and deadline.tzinfo is not None:
            deadline = deadline.astimezone(timezone.utc).replace(tzinfo=None)
        deadline_active = deadline is not None and self.mode != RunMode.REPLAY
        deadline_reached = False
        deferred_deadline: list[int] = []

        def is_deadline_error(exc: BaseException) -> bool:
            return (
                isinstance(exc, RuntimeError)
                and str(exc) == "FotMob ingestion deadline reached"
            )

        def defer_remaining(remaining_ids: Iterable[int]) -> None:
            nonlocal deadline_reached
            deadline_reached = True
            for pid in remaining_ids:
                if str(pid) not in terminal_outcomes:
                    deferred_deadline.append(int(pid))
                    terminal_outcomes[str(pid)] = "deferred"

        def finalize_result() -> OperationResult:
            if self.mode == RunMode.REPLAY:
                result.metadata["missing_raw_player_ids"] = sorted(
                    missing_raw_player_ids
                )
            if deadline_reached or deferred_deadline:
                result.metadata["deferred_reason"] = "deadline"
                result.metadata["deferred_by_deadline"] = len(deferred_deadline)
            attach_terminal_outcomes()
            return result

        def requests_for(values: Iterable[int], active_build: str):
            return [
                (
                    str(player_id),
                    f"https://www.fotmob.com/_next/data/{active_build}/players/"
                    f"{player_id}.json",
                    None,
                )
                for player_id in values
            ]

        if self.mode == RunMode.REPLAY and build_id is None:
            chunks = [due]
        elif deadline_active:
            chunks = [due[idx : idx + 25] for idx in range(0, len(due), 25)]
        else:
            chunks = [due]

        cached_build = build_id
        prefetch_pool = (
            ThreadPoolExecutor(max_workers=1)
            if len(chunks) > 1 and not (self.mode == RunMode.REPLAY and build_id is None)
            else None
        )
        prefetched_future = None
        prefetched_index: Optional[int] = None
        prefetched_build: Optional[str] = None
        try:
            for chunk_index, chunk in enumerate(chunks):
                if deadline_active and utc_now() >= deadline:
                    defer_remaining(
                        pid for rest in chunks[chunk_index:] for pid in rest
                    )
                    break
                if self.mode == RunMode.REPLAY and build_id is None:
                    target_keys: dict[str, Mapping[str, Any]] = {}
                    fetched: dict[str, FetchResult | Exception] = {}
                    for player_id in chunk:
                        previous = self.repository.latest_entity_raw_target(
                            "player", player_id
                        )
                        target_key = (
                            str(previous.get("target_key") or "")
                            if isinstance(previous, Mapping)
                            else ""
                        )
                        if not re.fullmatch(r"[0-9a-f]{64}", target_key):
                            missing_raw_player_ids.add(player_id)
                            fetched[str(player_id)] = RuntimeError(
                                "no raw-bearing v1/v2 player manifest for offline replay"
                            )
                        else:
                            target_keys[str(player_id)] = previous
                    fetched.update(self._replay_many_target_keys(target_keys))
                    current_build = None
                else:
                    if prefetched_future is not None and prefetched_index == chunk_index:
                        current_build = prefetched_build
                        try:
                            fetched = prefetched_future.result()
                        except Exception as exc:
                            if deadline_active and is_deadline_error(exc):
                                defer_remaining(
                                    pid for rest in chunks[chunk_index:] for pid in rest
                                )
                                break
                            raise
                        finally:
                            prefetched_future = None
                            prefetched_index = None
                            prefetched_build = None
                    else:
                        try:
                            current_build = cached_build or self._resolve_next_build_id()
                            cached_build = current_build
                        except Exception as exc:
                            if deadline_active and is_deadline_error(exc):
                                defer_remaining(
                                    pid for rest in chunks[chunk_index:] for pid in rest
                                )
                                break
                            result.record_exception(
                                f"Next build discovery: {type(exc).__name__}: {exc}", exc
                            )
                            for pid in (pid for rest in chunks[chunk_index:] for pid in rest):
                                terminal_outcomes[str(pid)] = "build_discovery_failure"
                            return finalize_result()
                        try:
                            fetched = self._fetch_many(requests_for(chunk, current_build))
                        except Exception as exc:
                            if deadline_active and is_deadline_error(exc):
                                defer_remaining(
                                    pid for rest in chunks[chunk_index:] for pid in rest
                                )
                                break
                            raise
                rotated: list[int] = []
                for key, outcome in fetched.items():
                    if (
                        not isinstance(outcome, Exception)
                        and outcome.outcome == FetchOutcome.NOT_AVAILABLE
                        and build_id is None
                        and self.mode != RunMode.REPLAY
                    ):
                        rotated.append(int(key))
                hit_chunk_deadline = False
                if rotated:
                    if deadline_active and utc_now() >= deadline:
                        hit_chunk_deadline = True
                        for pid in rotated:
                            fetched.pop(str(pid), None)
                        defer_remaining(rotated)
                    else:
                        try:
                            refreshed_build = self._resolve_next_build_id(force=True)
                            cached_build = refreshed_build
                            if refreshed_build != current_build:
                                fetched.update(
                                    self._fetch_many(
                                        requests_for(rotated, refreshed_build)
                                    )
                                )
                        except Exception as exc:
                            if deadline_active and is_deadline_error(exc):
                                hit_chunk_deadline = True
                                for pid in rotated:
                                    fetched.pop(str(pid), None)
                                defer_remaining(rotated)
                            else:
                                result.record_exception(
                                    f"Next build refresh: {type(exc).__name__}: {exc}", exc
                                )
                # Overlap fetching the next chunk with parsing/flushing the current
                # chunk when build id is stable and budget/deadline allow it.
                next_index = chunk_index + 1
                max_attempts = max(1, int(getattr(self.transport, "max_attempts", 1)))
                if (
                    prefetch_pool is not None
                    and prefetched_future is None
                    and next_index < len(chunks)
                    and not hit_chunk_deadline
                    and not rotated
                    and cached_build is not None
                    and getattr(self.transport, "stop_reason", None) != "ban"
                    and (not deadline_active or utc_now() < deadline)
                    and self.ledger.remaining_requests >= max_attempts
                ):
                    prefetched_build = cached_build
                    prefetched_index = next_index
                    prefetched_future = prefetch_pool.submit(
                        self._fetch_many,
                        requests_for(chunks[next_index], prefetched_build),
                    )
                for key, outcome in fetched.items():
                    if isinstance(outcome, Exception):
                        if deadline_active and is_deadline_error(outcome):
                            hit_chunk_deadline = True
                            defer_remaining([int(key)])
                            continue
                        result.record_exception(f"player {key}: {outcome}", outcome)
                        terminal_outcomes[str(key)] = (
                            "missing_raw_input"
                            if int(key) in missing_raw_player_ids
                            else "error"
                        )
                        continue
                    fetch = outcome
                    if not fetch.ok:
                        self._commit_for_fetch(fetch, target_type="player", entity_id=key)
                        self._record_failure(result, key, fetch)
                        terminal_outcomes[str(key)] = fetch.outcome.value
                        continue
                    if _is_source_missing_player(fetch.data):
                        self._commit_for_fetch(
                            fetch,
                            target_type="player",
                            status=ManifestStatus.NOT_AVAILABLE,
                            entity_id=key,
                            error_code="source_player_no_data",
                            error="player Next payload has null pageProps.data",
                        )
                        result.not_available += 1
                        result.metadata["intentional_not_available"] = (
                            int(result.metadata.get("intentional_not_available", 0)) + 1
                        )
                        terminal_outcomes[str(key)] = ManifestStatus.NOT_AVAILABLE.value
                        continue
                    if (
                        self._can_fast_path_not_modified(
                            fetch,
                            target_type="player",
                            force_dataset_write=repair_missing_snapshot,
                        )
                        is not None
                    ):
                        paths = self._commit_for_fetch(
                            fetch,
                            target_type="player",
                            status=ManifestStatus.NOT_MODIFIED,
                            entity_id=key,
                            datasets=(),
                        )
                        result.tables.extend(paths)
                        result.succeeded += 1
                        result.counts["players"] = result.counts.get("players", 0) + 1
                        terminal_outcomes[str(key)] = ManifestStatus.NOT_MODIFIED.value
                        continue
                    try:
                        observed = _aware_datetime(fetch.fetched_at) or utc_now()
                        row = self._player_snapshot_row(int(key), fetch.data, observed)
                        inventory, unknown = self._collect_inventory(
                            "player", fetch.data, target_key=fetch.target_key
                        )
                        if unknown:
                            raise CatalogShapeError(
                                f"unclassified player JSON paths: {list(unknown)}"
                            )
                        player_datasets = [
                            TableRows(
                                "fotmob_player_snapshots",
                                [row],
                                "player_snapshots",
                            ),
                        ]
                        if inventory:
                            player_datasets.append(
                                TableRows(
                                    "fotmob_field_inventory",
                                    inventory,
                                    "field_inventory",
                                    partition_cols=("target_type",),
                                )
                            )
                        paths = self._commit_for_fetch(
                            fetch,
                            target_type="player",
                            entity_id=key,
                            datasets=player_datasets,
                            expected_counts={"player_snapshots": 1},
                            capabilities={
                                "has_market_values": bool(row.get("market_values_json")),
                                "has_career_history": bool(row.get("career_history_json")),
                            },
                            unknown_paths=unknown,
                            # The missing-player collector selects identities by a
                            # typed-table anti-join. A byte-identical successful
                            # manifest is therefore evidence of the gap, not proof
                            # that this dataset may be suppressed.
                            force_dataset_write=repair_missing_snapshot,
                        )
                        result.tables.extend(paths)
                        result.succeeded += 1
                        result.counts["players"] = result.counts.get("players", 0) + 1
                        if repair_missing_snapshot:
                            result.metadata["typed_snapshot_writes"] = int(
                                result.metadata["typed_snapshot_writes"]
                            ) + 1
                        terminal_outcomes[str(key)] = ManifestStatus.SUCCESS.value
                    except Exception as exc:
                        result.record_exception(
                            f"player {key} parse: {type(exc).__name__}: {exc}", exc
                        )
                        failure_status = _failure_status(exc)
                        self._commit_for_fetch(
                            fetch,
                            target_type="player",
                            status=failure_status,
                            entity_id=key,
                            error_code=type(exc).__name__,
                            error=str(exc),
                        )
                        terminal_outcomes[str(key)] = failure_status.value
                if hit_chunk_deadline or (
                    deadline_active and utc_now() >= deadline
                ):
                    defer_remaining(
                        pid for rest in chunks[chunk_index + 1 :] for pid in rest
                    )
                    break
        finally:
            if prefetch_pool is not None:
                if prefetched_future is not None:
                    prefetched_future.cancel()
                prefetch_pool.shutdown(wait=True, cancel_futures=True)
        return finalize_result()

    @staticmethod
    def _resolved_coverage_hash(
        coverage: Optional[Mapping[str, Any]],
        counts: Optional[Mapping[str, int]],
        coverage_hash: Optional[str],
    ) -> str:
        if coverage_hash is not None:
            value = str(coverage_hash).strip()
            if not value:
                raise ValueError("coverage_hash must not be empty")
            return value
        return hashlib.sha256(
            _json(
                {
                    "coverage": dict(coverage or {}),
                    "counts": {
                        str(key): int(value) for key, value in (counts or {}).items()
                    },
                }
            ).encode("utf-8")
        ).hexdigest()

    def record_scope_source_gap(
        self,
        bundle: SeasonBundle,
        *,
        plan_signature: str,
        scope_entities: Iterable[str],
        source_gap_matches: Sequence[Mapping[str, Any]],
    ) -> tuple[list[str], dict[str, Any]]:
        """Resolve an explicit scope without claiming unavailable rows exist.

        Every finished match must have a successful published card or an exact
        raw-bearing absence with a valid historical review age. Flush dependencies before
        buffering the marker, so even a partial final flush cannot publish a
        resolution ahead of its evidence.
        """
        signature = str(plan_signature).strip()
        if not signature or not source_gap_matches:
            raise ValueError("source gap requires a plan and match evidence")
        expected = {str(match["match_id"]) for match in bundle.matches if match.get("finished")}
        proofs = {str(proof["match_id"]): dict(proof) for proof in source_gap_matches}
        if len(proofs) != len(source_gap_matches) or not set(proofs) <= expected:
            raise ValueError("source gap evidence must identify unique finished matches")
        available = set()
        for match_id in sorted(expected):
            target = canonicalize_target("matchDetails", {"matchId": match_id})
            if self.repository.latest_match_source(target.target_key) is not None:
                if match_id in proofs:
                    raise ValueError("source gap cannot replace successful match details")
                available.add(match_id)
                continue
            proof = proofs.get(match_id)
            match = next(match for match in bundle.matches if str(match["match_id"]) == match_id)
            committed = self._match_source_gap_proof(match, utc_now())
            if (
                proof is None or committed is None
                or any(proof.get(key) != committed[key] for key in (
                    "match_id", "target_key", "raw_uri", "content_hash", "run_id", "reason",
                ))
                or match_time(proof.get("observed_at")) != match_time(committed["observed_at"])
            ):
                raise ValueError(f"match {match_id} has no committed source gap proof")
        evidence = {
            "plan_signature": signature,
            "outcome": "source_gap",
            "reason": "source_data_not_found",
            "scope_entities": sorted(set(scope_entities)),
            "match_ids": sorted(expected),
            "available_match_ids": sorted(available),
            "source_gap_matches": [proofs[key] for key in sorted(proofs)],
        }
        paths = list(self.repository.flush())
        commit = TargetCommit(
            run_id=self.run_id,
            target_type="scope_source_gap",
            target_key=_completion_target_key(
                "scope_source_gap", bundle.scope.competition_id,
                bundle.scope.source_season_key, signature,
            ),
            status=ManifestStatus.NOT_AVAILABLE,
            competition_id=str(bundle.scope.competition_id),
            source_season_key=bundle.scope.source_season_key,
            entity_id=signature,
            observation_id=self.run_id,
            content_hash=hashlib.sha256(_json(evidence).encode("utf-8")).hexdigest(),
            capabilities=evidence,
            error_code="source_data_not_found",
            error="explicit historical scope resolved with source gaps",
            completed_at=utc_now(),
        )
        paths.extend(self.repository.commit(commit))
        return list(dict.fromkeys(paths)), evidence

    def record_scope_completion(
        self,
        competition_id: int,
        source_season_key: str,
        *,
        plan_signature: str,
        coverage: Optional[Mapping[str, Any]] = None,
        counts: Optional[Mapping[str, int]] = None,
        coverage_hash: Optional[str] = None,
    ) -> list[str]:
        """Commit a full season-scope coverage marker after all work succeeds."""

        scope = ScopeRef(int(competition_id), source_season_key)
        signature = str(plan_signature).strip()
        if not signature:
            raise ValueError("plan_signature must not be empty")
        normalized_counts = {
            str(key): int(value) for key, value in (counts or {}).items()
        }
        resolved_hash = self._resolved_coverage_hash(
            coverage, normalized_counts, coverage_hash
        )
        commit = TargetCommit(
            run_id=self.run_id,
            target_type="scope_completion",
            target_key=_completion_target_key(
                "scope_completion",
                scope.competition_id,
                scope.source_season_key,
                signature,
            ),
            status=ManifestStatus.SUCCESS,
            competition_id=str(scope.competition_id),
            source_season_key=scope.source_season_key,
            entity_id=signature,
            content_hash=resolved_hash,
            expected_counts=normalized_counts,
            capabilities={
                "plan_signature": signature,
                "coverage": dict(coverage or {}),
                "coverage_hash": resolved_hash,
            },
            completed_at=utc_now(),
        )
        return self.repository.commit(commit)

    def record_scope_attempt(
        self,
        competition_id: int,
        source_season_key: str,
        *,
        plan_signature: str,
        outcome: str,
        reason: str,
        next_retry_at: Optional[datetime] = None,
        attempt_identities: Iterable[str] = (),
    ):
        """Persist one automatic scheduler result in the ingest manifest."""

        return self.repository.record_scope_attempt(
            run_id=self.run_id,
            competition_id=int(competition_id),
            source_season_key=source_season_key,
            plan_signature=plan_signature,
            outcome=outcome,
            reason=reason,
            last_attempt_at=utc_now(),
            next_retry_at=next_retry_at,
            attempt_identities=attempt_identities,
        )

    def record_competition_completion(
        self,
        competition_id: int,
        *,
        plan_signature: str,
        coverage: Optional[Mapping[str, Any]] = None,
        counts: Optional[Mapping[str, int]] = None,
        coverage_hash: Optional[str] = None,
    ) -> list[str]:
        """Commit a competition-wide coverage marker (for transfer streams)."""

        resolved_competition_id = int(competition_id)
        signature = str(plan_signature).strip()
        if not signature:
            raise ValueError("plan_signature must not be empty")
        normalized_counts = {
            str(key): int(value) for key, value in (counts or {}).items()
        }
        resolved_hash = self._resolved_coverage_hash(
            coverage, normalized_counts, coverage_hash
        )
        commit = TargetCommit(
            run_id=self.run_id,
            target_type="competition_completion",
            target_key=_completion_target_key(
                "competition_completion",
                resolved_competition_id,
                None,
                signature,
            ),
            status=ManifestStatus.SUCCESS,
            competition_id=str(resolved_competition_id),
            entity_id=signature,
            content_hash=resolved_hash,
            expected_counts=normalized_counts,
            capabilities={
                "plan_signature": signature,
                "coverage": dict(coverage or {}),
                "coverage_hash": resolved_hash,
            },
            completed_at=utc_now(),
        )
        return self.repository.commit(commit)

    def report(
        self, operations: Sequence[OperationResult], started_at: datetime
    ) -> RunReport:
        stats = self.transport.snapshot_stats()
        transport = asdict(stats)
        # A proxy byte in a direct-only pipeline is a correctness failure, not
        # merely a surprising metric.
        if int(transport.get("proxy_bytes", 0)) != 0:
            operations = list(operations) + [
                OperationResult(
                    "proxy_invariant",
                    errors=[f"proxy_bytes={transport['proxy_bytes']} (expected 0)"],
                )
            ]
        return RunReport(
            run_id=self.run_id,
            mode=self.mode.value,
            started_at=started_at,
            completed_at=utc_now(),
            operations=list(operations),
            budget=self.ledger.as_dict(),
            transport=transport,
            stop_reason=getattr(self.transport, "stop_reason", None),
            blocked_until=getattr(self.transport, "blocked_until", None),
        )


__all__ = [
    "CatalogResult",
    "CompetitionDiscoveryResult",
    "FotMobIngestService",
    "OperationResult",
    "RunReport",
    "profile_probe_delay",
]
