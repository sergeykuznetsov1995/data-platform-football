#!/usr/bin/env python3
"""Измеритель вехи 1 SofaScore (#1355): доля матчей ядра, собранных за 24 ч после окончания.

Режимы:
  report [--dry-run] [--denominator PATH]
      observe (журнал первого наблюдения finished) + суточный итог одной строкой в stdout.
      Итог дня D (вчера по UTC) — матчи журнала с deadline < сегодня 00:00 UTC, ещё не
      отчитанные. Повторный запуск за тот же D печатает сохранённую строку.
      --dry-run ничего не пишет (журнал дополняется только в памяти).
  observe [--denominator PATH]
      только дополнить журнал.
  --c1 START END [--denominator PATH]
      воспроизведение замера C1 (окно старта [START, END), даты YYYY-MM-DD) без журнала:
      окончание = старт + 7200, закрытие = capture_complete журнала эндпоинтов (все 5
      терминальны: collected/source_404); ядро по старому правилу (211 ключей
      sofascore_veha1_c1_noncore.txt) и по файлу знаменателя.

Знаменатель — class == core в <SOFASCORE_RELEASE_ROOT>/configs/sofascore/denominator.tsv
(из /etc/data-platform/sofascore.env читается только строка SOFASCORE_RELEASE_ROOT=).
Матч → турнир: партиция SS-<id> (полоса SS) важнее; при её отсутствии —
tournament_unique_tournament_id расписания для партиций реестра дейли (ENG-… и т. п.,
полоса daily). Trino — только trino-ro.sh.
Закрытие матча и статусы пяти эндпоинтов — канонический журнал endpoint_journal.py
(шаблон sofascore_endpoint_journal.sql; источник сводки — journal_source в daily.jsonl):
матч закрыт, только когда все 5 эндпоинтов терминальны (collected/source_404).
Вердикт позднего finished (#2094) — по ключу visits артефактов обхода афиши
<SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR>/refresh-results/schedule-refresh-*.json.
Пишет только в /root/watchdog/state/sofascore_veha1/.
SQL-шаблоны sofascore_veha1_*.sql (closure — указатель на канонический журнал, без второй
семантики) и sofascore_veha1_c1_noncore.txt лежат рядом в deploy/sofascore/.
"""
from __future__ import annotations

import csv
import fcntl
import io
import json
import os
import subprocess
import sys
import tempfile
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

try:
    from .endpoint_journal import (
        CORE_ENDPOINTS,
        JOURNAL_COLUMNS,
        render_journal_sql,
        summarize_journal,
    )
except ImportError:  # прямой запуск скриптом: deploy/sofascore уже в sys.path
    from endpoint_journal import (
        CORE_ENDPOINTS,
        JOURNAL_COLUMNS,
        render_journal_sql,
        summarize_journal,
    )

TRINO = "/root/.claude/bin/trino-ro.sh"
TRINO_IDENTITY = "src_sofascore"
SS_ENV = "/etc/data-platform/sofascore.env"
TOOLS = Path(__file__).resolve().parent
STATE = Path("/root/watchdog/state/sofascore_veha1")
JOURNAL = STATE / "journal.jsonl"
DAILY = STATE / "daily.jsonl"
LOCK = STATE / ".lock"
OBSERVE_STATE = STATE / "observe.json"  # время прошлого observe: доказательство «поздно размечено»
CLOSURE_DAYS = 9
THRESHOLD = 99.0
OBSERVE_DAYS = 7
CHUNK = 2000
# Журнал эндпоинтов (endpoint_journal.py): терминальны collected (success/legitimate_empty)
# и source_404 (not_supported с HTTP 404); quarantine (schema_error) и not_collected
# (retryable_failure и т. п.) матч не закрывают. Порядок статусов — CORE_ENDPOINTS журнала.
TERMINAL = ("collected", "source_404")
ENDPOINTS = CORE_ENDPOINTS
JOURNAL_STATUS_KEYS = ("collected", "source_404", "quarantine", "not_collected")
JOURNAL_SOURCE = "schedule_core_x_ops_manifest_v1"
UNMARKED = ("notstarted", "inprogress", "postponed", "canceled", "interrupted", "suspended")
DENOM_COLUMNS = ["tournament_id", "capture_key", "name", "class", "queue_priority", "basis"]


class MeasureError(RuntimeError):
    pass


# ---------------------------------------------------------------- Trino / файлы
def _sql(name: str, **params: str) -> str:
    text = (TOOLS / f"sofascore_veha1_{name}.sql").read_text(encoding="utf-8")
    for key, value in params.items():
        text = text.replace("{" + key + "}", value)
    return text


def trino_rows(sql: str, ncols: int) -> list[list[str | None]]:
    """Строки ответа без сентинела; "" → None. Любое отклонение формата — MeasureError."""
    if len(sql.encode()) > 120_000:
        raise MeasureError("SQL длиннее 120 КБ (MAX_ARG_STRLEN)")
    cmd = [TRINO, "--identity", TRINO_IDENTITY, sql.lstrip()] if TRINO_IDENTITY else [TRINO, sql.lstrip()]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)  # 30.10: trino-ro.sh смотрит первую строку — ведущий перевод строки ронял запрос
    except subprocess.TimeoutExpired:
        raise MeasureError("trino: таймаут 600 с") from None
    if r.returncode != 0:
        raise MeasureError(f"trino: код {r.returncode}: {(r.stdout + r.stderr).strip()[:200]}")
    rows, sentinel = [], False
    for row in csv.reader(io.StringIO(r.stdout)):
        if not row:
            continue
        if len(row) != ncols:
            raise MeasureError(f"trino: неожиданный ответ: {','.join(row)[:200]}")
        if row[0] == "__sentinel__":
            sentinel = True
            continue
        rows.append([c if c != "" else None for c in row])
    if not sentinel:
        raise MeasureError("trino: нет строки __sentinel__ в ответе")
    return rows


def release_denominator() -> Path:
    try:
        for line in Path(SS_ENV).read_text(encoding="utf-8").splitlines():
            if line.startswith("SOFASCORE_RELEASE_ROOT="):
                root = line.split("=", 1)[1].strip().strip('"').strip("'")
                return Path(root) / "configs" / "sofascore" / "denominator.tsv"
    except OSError as exc:
        raise MeasureError(f"не читается {SS_ENV}: {type(exc).__name__}") from None
    raise MeasureError(f"в {SS_ENV} нет строки SOFASCORE_RELEASE_ROOT=")


def load_classes(path: Path) -> dict[int, str]:
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle, delimiter="\t", quoting=csv.QUOTE_NONE)
            if next(reader, None) != DENOM_COLUMNS:
                raise MeasureError(f"{path}: неожиданный заголовок")
            classes = {int(row[0]): row[3] for row in reader if row}
    except FileNotFoundError:
        raise MeasureError(f"файла знаменателя нет: {path}") from None
    except (OSError, ValueError, IndexError) as exc:
        raise MeasureError(f"{path}: {type(exc).__name__}") from None
    if not any(c == "core" for c in classes.values()):
        raise MeasureError(f"{path}: нет ни одного турнира core")
    return classes


def _int(value: str | None) -> int | None:
    return int(float(value)) if value not in (None, "") else None


def game_tournament(ss_league: str | None, reg_league: str | None, tut: str | None):
    """(tournament_id, lane, league): партиция SS (полоса актуалки) важнее дейли."""
    if ss_league and ss_league.startswith("SS-"):
        return int(ss_league[3:]), "SS", ss_league
    if reg_league:
        return _int(tut), "daily", reg_league
    return None, None, ss_league or reg_league


def read_journal() -> dict[str, dict]:
    journal: dict[str, dict] = {}
    if JOURNAL.exists():
        for line in JOURNAL.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                journal[str(rec["game_id"])] = rec
    return journal


def _atomic_write(path: Path, text: str) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".")
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.replace(tmp, path)


def write_journal(journal: dict[str, dict], observed_at: datetime) -> None:
    _atomic_write(JOURNAL, "".join(
        json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n" for rec in journal.values()
    ))
    _atomic_write(OBSERVE_STATE, json.dumps({"last_observe_at": int(observed_at.timestamp())}) + "\n")


def _iso(ts: float | None) -> str:
    if ts is None:
        return "-"
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M")


def release_runtime_dir() -> Path | None:
    """Каталог артефактов обхода афиши; нет строки — None (вердикты станут unknown, замер идёт)."""
    try:
        for line in Path(SS_ENV).read_text(encoding="utf-8").splitlines():
            if line.startswith("SOFASCORE_ALL_MENS_RUNTIME_HOST_DIR="):
                root = line.split("=", 1)[1].strip().strip('"').strip("'")
                return Path(root) / "refresh-results"
    except OSError:
        pass
    return None


def _ts(iso: str) -> float:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def load_visits(since_ts: float) -> tuple[dict[tuple[str, str], list], list[float]]:
    """(league, season) → [(fetched_at, pages, oldest_start, banked_at)] из артефактов обхода с
    mtime ≥ since_ts, и mtime всех артефактов, где ключ visits есть (улика «обход вёл журнал»).
    Битый JSON, артефакт без visits и запись не вида [iso, int, int|None] пропускаются: содержимое
    артефакта не должно ронять замер."""
    index: dict[tuple[str, str], list] = {}
    logs: list[float] = []
    folder = release_runtime_dir()
    if folder is None:
        return index, logs
    try:
        paths = list(folder.glob("schedule-refresh-*.json"))
    except OSError:
        return index, logs
    for path in paths:
        try:
            banked = path.stat().st_mtime
            if banked < since_ts:
                continue
            visits = json.loads(path.read_text(encoding="utf-8")).get("visits")
        except (OSError, ValueError, AttributeError):
            continue
        if not isinstance(visits, dict):
            continue
        logs.append(banked)
        for league, seasons in visits.items():
            if not isinstance(seasons, dict):
                continue
            for season, entry in seasons.items():
                try:
                    fetched_at, pages, oldest = entry
                    _ts(fetched_at)
                    if not isinstance(pages, int) or not (oldest is None or isinstance(oldest, int)):
                        continue
                except (TypeError, ValueError, AttributeError):
                    continue
                index.setdefault((league, season), []).append((fetched_at, pages, oldest, banked))
    return index, logs


def sweep_verdict(rec: dict, visits: dict[tuple[str, str], list], logs: list[float]) -> dict:
    """Кто опоздал с поздним finished (#2094): source_late / our_sweep_late / unknown.
    Без матча гарантированно прошли только визиты, легшие (banked_at) до T0 = prev_observe_at;
    L — последний из них в окне [старт, T0]. Недоказанное — на наш обход. Обход пишет визиты под
    SS-<tournament_id> и для лиг дейли тоже. oldest_start = None (цепочка не от last-0 или в партиции
    несколько сезонов источника) покрытия не доказывает → unknown."""
    start, t0 = rec["start_ts"], rec["prev_observe_at"]
    out = {"late_verdict": "unknown", "late_reason": "no_visit_log", "last_sweep_without_at": None,
           "next_sweep_at": None, "sweep_pages": None, "sweep_oldest_start": None}
    if not any(start <= banked <= t0 for banked in logs):
        return out
    if rec.get("tournament_id") is None:
        return {**out, "late_reason": "no_tournament"}
    key = (f"SS-{rec['tournament_id']}", rec["season"])
    seen = sorted(visits.get(key, []), key=lambda v: (v[3], _ts(v[0])))
    before = [v for v in seen if start <= v[3] <= t0]
    if not before:
        return {**out, "late_verdict": "our_sweep_late", "late_reason": "not_visited"}
    fetched_at, pages, oldest, _banked = last = before[-1]
    out.update(last_sweep_without_at=fetched_at, sweep_pages=pages, sweep_oldest_start=oldest)
    if _ts(fetched_at) >= start + 86400:
        if oldest is not None and oldest <= start:
            return {**out, "late_verdict": "source_late", "late_reason": "page_covered"}
        return {**out, "late_reason": "beyond_pages"}
    after = [v[0] for v in seen[seen.index(last) + 1:] if _ts(v[0]) > _ts(fetched_at)]
    return {**out, "late_verdict": "our_sweep_late", "late_reason": "visit_before_24h",
            "next_sweep_at": min(after, key=_ts) if after else None}


# ---------------------------------------------------------------- observe
def read_last_observe() -> int | None:
    try:
        return int(json.loads(OBSERVE_STATE.read_text(encoding="utf-8"))["last_observe_at"])
    except (OSError, ValueError, KeyError, TypeError):
        return None


def status_debt(now: datetime, *, include_finished: bool = False) -> list[list[str | None]]:
    """Latest natural keys, then one lane per game; no seven-day expiry of debt."""
    year = now.year
    seasons = (str(year), f"{(year - 1) % 100:02d}{year % 100:02d}",
               f"{year % 100:02d}{(year + 1) % 100:02d}")
    slugs = ", ".join(f"'{season}'" for season in seasons)
    excluded = "'postponed', 'canceled'" if include_finished else "'finished', 'postponed', 'canceled'"
    return trino_rows(f"""
WITH ranked AS (
    SELECT *, row_number() OVER (
        PARTITION BY league, season, game_id ORDER BY _ingested_at DESC
    ) AS rn
    FROM iceberg.bronze.sofascore_schedule
), games AS (
    SELECT *, row_number() OVER (
        PARTITION BY game_id
        ORDER BY CASE WHEN league LIKE 'SS-%' THEN 1 ELSE 0 END, _ingested_at DESC
    ) AS game_rn
    FROM ranked WHERE rn = 1
)
SELECT CAST(game_id AS varchar), CAST(CAST(start_timestamp AS bigint) AS varchar),
       CASE WHEN league LIKE 'SS-%' THEN league END,
       CASE WHEN league LIKE 'SS-%' THEN CAST(season AS varchar) END,
       CASE WHEN league NOT LIKE 'SS-%' THEN league END,
       CASE WHEN league NOT LIKE 'SS-%' THEN CAST(season AS varchar) END,
       CAST(tournament_unique_tournament_id AS varchar),
       coalesce(status_type, 'unknown'), CAST(_ingested_at AS varchar)
FROM games
WHERE game_rn = 1 AND CAST(season AS varchar) IN ({slugs})
  AND start_timestamp < {int(now.timestamp()) - 86400}
  AND coalesce(status_type, 'unknown') NOT IN ({excluded})
UNION ALL SELECT '__sentinel__', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
""", 9)


def _remember_endpoint_closures(journal: dict[str, dict], latest: dict[str, list]) -> None:
    """Keep the first closure witnessed by the endpoint journal and preserve legacy timestamps."""
    for gid, info in latest.items():
        rec = journal.get(gid)
        if rec is not None and info[0] is not None and rec.get("endpoint_journal_closed_at") is None:
            rec["endpoint_journal_closed_at"] = float(info[0])
            if rec.get("closed_at") is None:
                rec["closed_at"] = rec["endpoint_journal_closed_at"]


def observe(journal: dict[str, dict], now: datetime, *, debt_rows=None) -> tuple[int, dict[str, list]]:
    """В памяти: (1) дописать finished-матчи со стартом за 7 суток, которых нет в журнале, с отметкой
    прошлого observe; (2) запомнить в записи первое увиденное закрытие (closed_at) — MERGE журнала
    эндпоинтов перезаписывает updated_at терминальных строк, поэтому закрытие, посчитанное в Trino
    повторно, со временем уезжает вперёд; уже зафиксированное закрытие не перезаписывается.
    Возвращает (добавлено, последние состояния незакрытых)."""
    prev_observe = read_last_observe()
    until = int(now.timestamp())
    since = until - OBSERVE_DAYS * 86400
    rows = trino_rows(_sql("observe", since=str(since), until=str(until)), 8)
    added = 0
    visits = None
    for gid, st, change, ss_league, ss_season, reg_league, reg_season, tut in rows:
        if st is None:
            continue
        previous = journal.get(gid)
        if previous is not None and previous.get("latest_status", previous.get("status_first_seen")) == "finished":
            continue
        start = int(st)
        tid, lane, league = game_tournament(ss_league, reg_league, tut)
        change_ts = _int(change)
        if change_ts is not None and start + 45 * 60 <= change_ts <= start + 4 * 3600:
            end, end_source = change_ts, "changes_change_timestamp"
        else:
            end, end_source = start + 7200, "start+7200"
        journal[gid] = {
            **(previous or {}),
            "game_id": gid,
            "tournament_id": tid,
            "lane": lane,
            "league": league,
            "season": reg_season if lane == "daily" else ss_season,
            "start_ts": start,
            "end_ts": end,
            "end_source": end_source,
            "source_change_ts": change_ts,
            "deadline_ts": end + 86400,
            "first_seen_finished_at": int(now.timestamp()),
            "prev_observe_at": prev_observe,
            "status_first_seen": (previous or {}).get("status_first_seen", "finished"),
            "latest_status": "finished",
        }
        if previous is not None:
            journal[gid]["first_seen_finished_at"] = previous.get("first_seen_finished_at", until)
        else:
            added += 1
        if seen_late(journal[gid]) and "late_verdict" not in journal[gid]:
            try:  # улика справочная: никакой сбой в ней не должен отнять цифру вехи
                if visits is None:
                    visits = load_visits(since - 86400)
                journal[gid].update(sweep_verdict(journal[gid], *visits))
            except Exception as exc:  # noqa: BLE001
                journal[gid].update(late_verdict="unknown", late_reason=f"verdict_error: {type(exc).__name__}")
    for gid, st, ss_league, ss_season, reg_league, reg_season, tut, status, ingested in (
        status_debt(now) if debt_rows is None else debt_rows
    ):
        if gid in journal or st is None:
            continue
        start = int(st)
        tid, lane, league = game_tournament(ss_league, reg_league, tut)
        journal[gid] = {
            "game_id": gid, "tournament_id": tid, "lane": lane, "league": league,
            "season": reg_season if lane == "daily" else ss_season,
            "start_ts": start, "end_ts": None, "end_source": None,
            "deadline_ts": start + 86400, "status_deadline_ts": start + 86400,
            "measurement_deadline_ts": start + 86400,
            "status_first_seen": status, "latest_status": status,
            "status_debt": True, "schedule_ingested_at": ingested,
            "prev_observe_at": prev_observe,
        }
        added += 1
    horizon = until - CLOSURE_DAYS * 86400
    open_ids = [g for g, rec in journal.items()
                if rec["start_ts"] >= horizon and rec.get("endpoint_journal_closed_at") is None
                and (rec.get("closed_at") is None or not rec.get("reported_day"))]
    latest = closures(open_ids)
    _remember_endpoint_closures(journal, latest)
    return added, latest


def seen_late(rec: dict) -> bool:
    """finished увиден НАМИ позже 24 ч после старта: прошлый observe был позже старт + 24 ч и матча
    finished в bronze не видел. Это не доказывает позднюю разметку ИСТОЧНИКОМ (мог отстать наш сбор
    афиши; changes_change_timestamp — время последней правки, не перехода в finished), поэтому матч
    ОСТАЁТСЯ в знаменателе, а число печатается справочно (Astra #1355, круг 3). Улика «кто опоздал» —
    late_verdict в записи (#2094, sweep_verdict по визитам обхода афиши); решение о знаменателе —
    за владельцем по недельной сводке вердиктов."""
    prev = rec.get("prev_observe_at")
    return (rec.get("first_seen_finished_at") is not None
            and prev is not None and prev - rec["start_ts"] > 86400)


# ---------------------------------------------------------------- report
def closures(game_ids: list[str]) -> dict[str, list]:
    """Состояния матчей по каноническому журналу эндпоинтов (render_journal_sql +
    summarize_journal), а не по compatibility-таблице capture_status: {gid: [closed_at,
    observed_at, статусы 5 эндпоинтов в порядке CORE_ENDPOINTS]}. Закрытие (closed_at) —
    только capture_complete: все 5 эндпоинтов collected/source_404; сентинел отбрасывает
    trino_rows. Пустой список — {} без похода в Trino."""
    out: dict[str, list] = {}
    for i in range(0, len(game_ids), CHUNK):
        try:
            rows = trino_rows(render_journal_sql(game_ids[i:i + CHUNK]), len(JOURNAL_COLUMNS))
            summary = summarize_journal(dict(zip(JOURNAL_COLUMNS, row)) for row in rows)
        except ValueError as exc:
            raise MeasureError(f"журнал эндпоинтов: {exc}") from None
        for gid, match in summary.items():
            out[gid] = [match.closed_at, match.observed_at,
                        *(match.statuses.get(endpoint) for endpoint in CORE_ENDPOINTS)]
    return out


def unmarked(classes: dict[int, str], now: datetime) -> Counter:
    until = int(now.timestamp()) - 86400
    since = int(now.timestamp()) - OBSERVE_DAYS * 86400
    statuses = ", ".join(f"'{s}'" for s in UNMARKED)
    counts: Counter = Counter()
    for _gid, status, ss_league, reg_league, tut in trino_rows(
        _sql("unmarked", since=str(since), until=str(until), statuses=statuses), 5
    ):
        tid, _lane, _league = game_tournament(ss_league, reg_league, tut)
        if tid is not None and classes.get(tid) == "core":
            counts[status] += 1
    return counts


def report(classes: dict[int, str], denominator: Path, dry_run: bool) -> str:
    now = datetime.now(timezone.utc)
    day = now.date() - timedelta(days=1)
    cutoff = datetime.combine(now.date(), time(0), timezone.utc).timestamp()
    if dry_run:  # сухой прогон ничего не создаёт и не берёт замок
        return _report_locked(classes, denominator, now, day, cutoff, True)
    STATE.mkdir(parents=True, exist_ok=True)
    with open(LOCK, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _report_locked(classes, denominator, now, day, cutoff, False)


def read_daily() -> list[dict]:
    """Итоги дней; битая строка (старый обрыв записи) пропускается, а не роняет измеритель."""
    rows = []
    if DAILY.exists():
        for line in DAILY.read_text(encoding="utf-8").splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict) and row.get("day"):
                rows.append(row)
    return rows


def _report_locked(classes, denominator, now, day, cutoff, dry_run: bool) -> str:
    daily = read_daily()
    for row in daily:
        if row["day"] == day.isoformat():
            return row["line"]
    journal = read_journal()
    current_rows = status_debt(now, include_finished=True)
    debt_rows = [row for row in current_rows if row[7] != "finished"]
    current_total = sum(classes.get(game_tournament(row[2], row[4], row[6])[0]) == "core"
                        for row in current_rows)
    added, latest = observe(journal, now, debt_rows=debt_rows)
    current_debt = []
    for gid, st, ss_league, _ss_season, reg_league, _reg_season, tut, status, ingested in debt_rows:
        tid, lane, _league = game_tournament(ss_league, reg_league, tut)
        if classes.get(tid) == "core" and st is not None:
            current_debt.append({
                "game_id": gid, "status": status, "lane": lane,
                "age_hours": round((now.timestamp() - int(st)) / 3600, 1),
                "schedule_ingested_at": ingested,
            })
    current_statuses = Counter(rec["status"] for rec in current_debt)
    current_share = 100.0 * len(current_debt) / current_total if current_total else None
    current_share_txt = f"{current_share:.2f} %" if current_share is not None else "не наблюдается"
    # Обрыв после записи журнала и до daily.jsonl оставляет reported_day = X без итога X. Такие записи
    # (любого X, не только сегодняшнего) снова входят в due и отчитываются этим днём — не теряются.
    done_days = {row["day"] for row in daily}
    due = [rec for rec in journal.values()
           if rec.get("measurement_deadline_ts", rec["deadline_ts"]) < cutoff
           and (not rec.get("reported_day") or rec["reported_day"] not in done_days)]
    core = [rec for rec in due if classes.get(rec["tournament_id"]) == "core"]
    late = [rec for rec in core if seen_late(rec)]
    # endpoint_status_counts нужен каждому due-матчу, а observe прочитал только незакрытые
    # за 9 суток — дочитываем остальных, чтобы counts не были молча неполными.
    pending = [rec["game_id"] for rec in due if rec["game_id"] not in latest]
    if pending:
        remaining = closures(pending)
        _remember_endpoint_closures(journal, remaining)
        latest.update(remaining)
    # Записи до #2094 вердикта не имеют — считаются «неизвестно», задним числом не пересчитываются.
    verdicts = Counter(rec.get("late_verdict", "unknown") for rec in late)
    verdicts_by_league: dict[str, Counter] = {}
    for rec in late:
        verdicts_by_league.setdefault(rec["league"] or "?", Counter())[rec.get("late_verdict", "unknown")] += 1
    population = core
    lanes = {"SS": [0, 0], "daily": [0, 0]}
    misses: Counter = Counter()
    violators = []
    ok = 0
    for rec in population:
        info = latest.get(rec["game_id"])
        closed_at = rec.get("endpoint_journal_closed_at")
        hit = (not rec.get("status_debt") and closed_at is not None
               and closed_at <= rec["deadline_ts"])
        lane = lanes.setdefault(rec["lane"] or "?", [0, 0])
        lane[1] += 1
        if hit:
            ok += 1
            lane[0] += 1
            continue
        misses[rec["tournament_id"]] += 1
        if rec.get("status_debt"):
            missing = "status overdue: " + rec["status_first_seen"]
        elif closed_at is not None:
            missing = "terminal after deadline"
        elif info is None:
            missing = "no journal rows"
        else:
            missing = ",".join(
                name for name, st in zip(ENDPOINTS, info[2:]) if st not in TERMINAL
            ) or "terminal after deadline"
        violators.append([rec["game_id"], rec["league"], rec["season"] or "-",
                          _iso(rec["start_ts"]), _iso(rec["deadline_ts"]),
                          _iso(closed_at), missing,
                          rec.get("late_verdict", "-") if seen_late(rec) else "-",
                          rec.get("last_sweep_without_at") or "-"])
    debt = Counter(rec["status_first_seen"] for rec in core if rec.get("status_debt"))
    endpoint_status: Counter = Counter()
    for rec in population:
        info = latest.get(rec["game_id"])
        if info is not None:
            endpoint_status.update(st for st in info[2:] if st is not None)
    endpoint_counts = {st: endpoint_status.get(st, 0) for st in JOURNAL_STATUS_KEYS}
    n = len(population)
    share = 100.0 * ok / n if n else 0.0
    mark = "✅" if n > 0 and share >= THRESHOLD else "⛔"
    un = unmarked(classes, now)
    vfile = STATE / f"{day.isoformat()}.tsv"
    share_txt = f"{share:.1f}".replace(".", ",")
    line = (
        f"• веха 1 SofaScore за {day:%d.%m} (UTC): ядро ≤ 24 ч {ok}/{n} = "
        f"{share_txt} % {mark} (порог ≥ 99 %; "
        f"SS {lanes['SS'][0]}/{lanes['SS'][1]}, дейли {lanes['daily'][0]}/{lanes['daily'][1]}); "
        f"журнал ({JOURNAL_SOURCE}): collected {endpoint_counts['collected']}, "
        f"source_404 {endpoint_counts['source_404']}, quarantine {endpoint_counts['quarantine']}, "
        f"not_collected {endpoint_counts['not_collected']}; "
        f"finished увиден позже 24 ч после старта {len(late)} (в знаменателе; источник опоздал {verdicts['source_late']}, "
        f"наш обход {verdicts['our_sweep_late']}, неизвестно {verdicts['unknown']}); не размечено: notstarted {un['notstarted']}, "
        f"inprogress {un['inprogress']}, postponed {un['postponed']}, "
        f"canceled {un['canceled']}; долг статусов в знаменателе {sum(debt.values())}: "
        f"{dict(debt)}; текущий долг {len(current_debt)}/{current_total} = "
        f"{current_share_txt}: {dict(current_statuses)}; "
        f"нарушители → {vfile}"
    )
    if dry_run:
        return line + f" [dry-run, в журнал бы добавлено {added}]"
    # Порядок записи: нарушители → журнал → daily.jsonl (точка фиксации дня, атомарная перезапись).
    # Обрыв до daily.jsonl: следующий прогон (в любой день) берёт эти записи снова — см. due выше.
    _atomic_write(vfile, "".join(
        "\t".join(str(c) for c in row) + "\n" for row in
        [["game_id", "league", "season", "start", "deadline", "closed_at", "missing_endpoints",
          "late_verdict", "last_sweep_without"],
         *violators]
    ))
    summary = {
        "day": day.isoformat(), "measured_at": now.isoformat(timespec="seconds"),
        "denominator": str(denominator), "core_in24": ok, "core_total": n,
        "share": round(share, 2), "pass": mark == "✅", "threshold": THRESHOLD,
        "lanes": {k: {"in24": v[0], "total": v[1]} for k, v in lanes.items()},
        "seen_finished_late_in_denominator": len(late), "unmarked": dict(un),
        "endpoint_status_counts": endpoint_counts,
        "journal_source": JOURNAL_SOURCE,
        "late_verdicts": {k: verdicts[k] for k in ("source_late", "our_sweep_late", "unknown")},
        "late_verdicts_by_league": {k: dict(v) for k, v in sorted(verdicts_by_league.items())},
        "top_misses": [[tid, cnt] for tid, cnt in misses.most_common(10)],
        "status_debt_current": dict(current_statuses),
        "status_debt_current_total": current_total,
        "status_debt_current_share": round(current_share, 2) if current_share is not None else None,
        "status_debt_current_details": current_debt,
        "status_debt_in_denominator": dict(debt),
        "status_debt_share": round(100.0 * sum(debt.values()) / n, 2) if n else None,
        "status_debt_details": [
            {"game_id": rec["game_id"], "status": rec["status_first_seen"],
             "lane": rec["lane"], "age_hours": round((now.timestamp() - rec["start_ts"]) / 3600, 1),
             "schedule_ingested_at": rec.get("schedule_ingested_at")}
            for rec in core if rec.get("status_debt")
        ],
        "journal_added": added, "violators_file": str(vfile), "line": line,
    }
    for rec in due:
        rec["reported_day"] = day.isoformat()
    write_journal(journal, now)
    _atomic_write(DAILY, "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in [*daily, summary]))
    return line


# ---------------------------------------------------------------- C1
def c1(classes: dict[int, str], start: date, end: date) -> str:
    since = int(datetime.combine(start, time(0), timezone.utc).timestamp())
    until = int(datetime.combine(end, time(0), timezone.utc).timestamp())
    noncore_old = set((TOOLS / "sofascore_veha1_c1_noncore.txt").read_text().split())
    rows = trino_rows(_sql("c1", since=str(since), until=str(until)), 5)
    closed = closures([row[0] for row in rows])  # только capture_complete/closed_at журнала
    old = {"core": [0, 0, 0], "noncore": [0, 0, 0]}  # fin, closed_ever, in24
    new = {"core": [0, 0, 0], "noncore": [0, 0, 0]}
    for gid, st, ss_league, reg_league, tut in rows:
        start_ts = int(st)
        is_old_core = not (ss_league in noncore_old and not reg_league)
        tid, _lane, _league = game_tournament(ss_league, reg_league, tut)
        is_new_core = tid is not None and classes.get(tid) == "core"
        info = closed.get(gid)
        closed_ts = info[0] if info is not None else None
        in24 = closed_ts is not None and closed_ts <= start_ts + 7200 + 86400
        for bucket, flag in ((old, is_old_core), (new, is_new_core)):
            cell = bucket["core" if flag else "noncore"]
            cell[0] += 1
            cell[1] += closed_ts is not None
            cell[2] += in24
    fin = len(rows)
    in24 = old["core"][2] + old["noncore"][2]
    lines = [
        f"C1 окно старта {start}–{end} (UTC): finished {fin} (замер C1 22.09 — 3 074; "
        f"разница {fin - 3074:+d}: размечены finished после замера C1; этим режимом не проверяется — "
        f"первого наблюдения в расписании нет, MERGE перезаписывает _ingested_at), ≤ 24 ч всего {in24}",
        f"  старое правило (211 ключей): ядро {old['core'][2]}/{old['core'][0]} "
        f"(закрыто когда-либо {old['core'][1]}), не ядро {old['noncore'][2]}/{old['noncore'][0]}",
        f"  файл знаменателя: ядро {new['core'][2]}/{new['core'][0]} "
        f"(закрыто когда-либо {new['core'][1]}), не ядро {new['noncore'][2]}/{new['noncore'][0]}",
    ]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    args = list(argv)
    denominator = None
    if "--denominator" in args:
        i = args.index("--denominator")
        denominator = Path(args[i + 1])
        del args[i:i + 2]
    dry_run = "--dry-run" in args
    args = [a for a in args if a != "--dry-run"]
    try:
        path = denominator or release_denominator()
        classes = load_classes(path)
        if args[:1] == ["--c1"] and len(args) == 3:
            print(c1(classes, date.fromisoformat(args[1]), date.fromisoformat(args[2])))
        elif args == ["report"]:
            print(report(classes, path, dry_run))
        elif args == ["observe"]:
            now = datetime.now(timezone.utc)
            if dry_run:
                journal = read_journal()
                added, _ = observe(journal, now)
            else:
                STATE.mkdir(parents=True, exist_ok=True)
                with open(LOCK, "a") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    journal = read_journal()
                    added, _ = observe(journal, now)
                    write_journal(journal, now)
            print(f"observe: добавлено {added}, в журнале {len(journal)}")
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except MeasureError as exc:
        print(f"⚠️ измеритель вехи 1: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
