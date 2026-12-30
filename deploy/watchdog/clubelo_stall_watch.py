#!/usr/bin/env python3
"""Сторож простоя ClubElo (#1464, правка #1465; эпик #1459, реестр R-56/R-05).

Сбор ClubElo падал 24 дня подряд, а Telegram получал по сообщению на каждую упавшую задачу.
Колбэк задач снят (#1464), прямой Telegram из daily.py снят (#1465) — одна тревога здесь.
#1465: тревога по НАШЕЙ стороне, а не по сайту. Сайт молчит сутками (дата не меняется ≥ 47 ч,
замер окна, эпик #1459) — это не простой сбора. Условие (раз в час), когда
dag_ingest_clubelo не на паузе (метабаза общего стека):
  (а) нет успешной выборки /Ranking (iceberg.bronze.clubelo_raw_page: page='/Ranking',
      http_status=200, rating_date IS NOT NULL) дольше FETCH_H = 12 ч; таблица есть, а выборок
      нет вовсе — отсчёт от первого такого наблюдения сторожа (state.seen);
  (б) дата последней выборки видна на сайте (первая выборка с ней) дольше SNAPSHOT_H = 12 ч, а
      полного снимка этой даты в iceberg.bronze.clubelo_rank_snapshot сторож ещё не видел.
raw_page — append-only (сырьё пишется до парсинга), поэтому его времена не сдвигаются перезаписью.
Полный снимок (is_full — ЕДИНСТВЕННОЕ место правила, сводка morning_report.py берёт его отсюда):
NOT is_provisional ≥ ⌈0,95·1741⌉ = 1654 и ≥ 95 % предыдущей даты снимка. Каждый тик (не на паузе,
Trino ответил) сторож пишет в state.first_full первый момент, когда увидел полный снимок даты, и
больше его не меняет: партиция снимка переписывается каждым прогоном, её времена сдвигаются, а
этот момент — нет. Сводка считает по нему лаг даты (#1465, ревью Astra р1 п.1); точность — час
(cron), оценка сверху.
Эпизод: ключ «nofetch» (а) или «nosnap:<дата>» (б). Новый ключ — тревога; тот же — молчим,
напоминание не чаще раза в 24 ч от последней доставки; условие ушло — отбой одной строкой
(только если 🔴 дошла). Issue сторож не заводит. На паузе, без таблиц, при недоступной
метабазе/Trino — молчит, эпизод не трогает; на паузе недосланное снимается. Telegram — напрямую
через API бота с проверкой ответа, неподтверждённое ждёт в state.pending (образец —
transfermarkt_stall_watch.py).
Cron: 40 * * * *. Ручной прогон: --dry-run (ничего не шлёт и state не пишет) [--now ISO].
"""
import argparse
import fcntl
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

METADB = "postgres"          # общий стек (morning_report.METADBS)
DAG_ID = "dag_ingest_clubelo"
# Чтения bronze — от src_clubelo (#2132): счётчик Trino относит их к источнику.
TRINO = "/root/watchdog/clubelo_trino_ro.sh"
SNAPSHOT = "iceberg.bronze.clubelo_rank_snapshot"
RAW = "iceberg.bronze.clubelo_raw_page"
STATE_DEFAULT = Path("/root/watchdog/state/clubelo_stall_state.json")
FETCH_H = 12
SNAPSHOT_H = 12
EXPECTED_CLUBS = 1741               # scrapers/clubelo/daily.py EXPECTED_CLUBS
MIN_PCT = 95                        # daily.py MIN_COMPLETENESS = 0.95
MIN_CLUBS = -(-EXPECTED_CLUBS * MIN_PCT // 100)   # ⌈0,95·1741⌉ = 1654, как daily.check_completeness (G1)
LOOKBACK_DAYS = 60                  # как CLUBELO_LOOKBACK_DAYS сводки
REMIND_H = 24
PENDING_MAX = 10
SENTINEL = "__sentinel__"
NO_FETCH = "nofetch"
NO_ROWS = "none"                    # state.seen: таблица есть, выборок нет — с какого тика
TG_ENV = Path("/root/.claude/telegram.env")


def psql(sql, timeout=40):
    """(ok, stdout): ok=False — метабаза недоступна или запрос упал."""
    try:
        r = subprocess.run(["docker", "exec", METADB, "psql", "-U", "airflow",
                            "-d", "airflow", "-tAc", sql],
                           capture_output=True, text=True, timeout=timeout)
    except (subprocess.TimeoutExpired, OSError):
        return False, ""
    return r.returncode == 0, r.stdout


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def fmt_ts(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def dag_paused():
    """True/False или None — метабаза не ответила (SQL как morning_report.paused())."""
    ok, out = psql(f"SELECT dag_id FROM dag WHERE is_paused AND dag_id IN ('{DAG_ID}') "
                   f"UNION ALL SELECT '{SENTINEL}'")
    rows = {ln.strip() for ln in out.splitlines() if ln.strip()}
    if not ok or SENTINEL not in rows:
        return None
    return DAG_ID in rows


def trino(sql):
    """Строки ответа списками полей или None — Trino недоступен/запрос упал."""
    try:
        r = subprocess.run([TRINO, sql], capture_output=True, text=True, timeout=240)
    except (subprocess.TimeoutExpired, OSError):
        return None
    if r.returncode != 0:
        return None
    return [[c.strip('"') for c in ln.strip().split('","')] for ln in r.stdout.splitlines() if ln.strip()]


FETCH_SQL = f"""WITH last AS (
  SELECT rating_date, fetched_at FROM {RAW}
  WHERE page = '/Ranking' AND http_status = 200 AND rating_date IS NOT NULL
  ORDER BY fetched_at DESC LIMIT 1),
seen AS (
  SELECT min(r.fetched_at) AS first_seen FROM {RAW} r JOIN last l ON r.rating_date = l.rating_date
  WHERE r.page = '/Ranking' AND r.http_status = 200),
snap AS (
  SELECT count_if(NOT s.is_provisional) AS clubs FROM {SNAPSHOT} s JOIN last l ON s.rating_date = l.rating_date)
SELECT cast(l.rating_date AS varchar), cast(l.fetched_at AS varchar), cast(f.first_seen AS varchar),
       cast(n.clubs AS varchar)
FROM last l CROSS JOIN seen f CROSS JOIN snap n"""


def need_prev(prev_clubs):
    """Порог от предыдущей даты снимка: ⌈0,95·N⌉ (G2); None — предыдущей даты нет."""
    return None if prev_clubs is None else -(-prev_clubs * MIN_PCT // 100)


def is_full(clubs, prev_clubs):
    """Полный снимок даты — единое правило для сторожа и сводки."""
    need = need_prev(prev_clubs)
    return clubs >= MIN_CLUBS and (need is None or clubs >= need)


def full_dates(counts):
    """counts: [(rating_date ISO, клубов NOT is_provisional)] снимков → множество полных дат
    (предыдущая дата — предыдущий по порядку снимок, как в сводке)."""
    out, prev = set(), None
    for d, clubs in sorted(counts):
        if is_full(clubs, prev):
            out.add(d)
        prev = clubs
    return out


def load_first_full(path=STATE_DEFAULT):
    """{rating_date: первый момент полного снимка, aware UTC} из state сторожа; {} — нет файла."""
    try:
        raw = json.loads(Path(path).read_text()).get("first_full") or {}
        return {d: parse_ts(ts) for d, ts in raw.items()}
    except (OSError, ValueError, AttributeError, TypeError):
        return {}


def snapshot_counts(now):
    """[(rating_date, клубов)] снимков за LOOKBACK_DAYS или None — Trino не ответил."""
    lo = (now - timedelta(days=LOOKBACK_DAYS)).date().isoformat()
    rows = trino(f"SELECT * FROM (SELECT cast(rating_date AS varchar), cast(count_if(NOT is_provisional) AS varchar) "
                 f"FROM {SNAPSHOT} WHERE rating_date >= DATE '{lo}' GROUP BY rating_date) q "
                 f"UNION ALL SELECT '{SENTINEL}', ''")
    if rows is None:
        return None
    try:
        return [(r[0], int(r[1])) for r in rows if r and r[0] != SENTINEL]
    except (IndexError, ValueError):
        return None


def note_full(state, counts, now):
    """Запоминает первый момент, когда полный снимок даты увиден; старое не трогает."""
    first = state["first_full"]
    for d in full_dates(counts):
        first.setdefault(d, fmt_ts(now))
    for d in sorted(first)[:-LOOKBACK_DAYS]:
        first.pop(d, None)


def latest_fetch():
    """("ok", {date, last, first_seen, clubs}) | ("no_table", None) | ("no_rows", None) |
    ("error", None). Времена — naive UTC из Trino, возвращаются с поясом UTC."""
    # Строка-сентинел: пустой ответ trino-ro.sh считает падением.
    rows = trino(f"SELECT * FROM ({FETCH_SQL}) q UNION ALL SELECT '{SENTINEL}', '', '', ''")
    if rows is None:
        tables = trino("SHOW TABLES FROM iceberg.bronze LIKE 'clubelo%'")
        have = {t[0] for t in tables or [] if t}
        if tables is not None and not {"clubelo_rank_snapshot", "clubelo_raw_page"} <= have:
            return "no_table", None
        return "error", None
    rows = [r for r in rows if r and r[0] != SENTINEL]
    if not rows:
        return "no_rows", None
    try:
        date_, last, first, clubs = rows[0]
        utc = lambda v: datetime.fromisoformat(v).replace(tzinfo=timezone.utc)
        return "ok", {"date": date_, "last": utc(last), "first_seen": utc(first), "clubs": int(clubs)}
    except (ValueError, TypeError):
        return "error", None


def tg_send(text):
    """Тем же ботом и чатом, что tg-send.sh, но с проверкой ответа API."""
    try:
        env = dict(ln.split("=", 1) for ln in TG_ENV.read_text().splitlines()
                   if "=" in ln and not ln.lstrip().startswith("#"))
        token = env["TELEGRAM_BOT_TOKEN"].strip().strip("'\"")
        chat = env["TELEGRAM_CHAT_ID"].strip().strip("'\"")
        r = subprocess.run(["curl", "-s", "--max-time", "10",
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            "-d", f"chat_id={chat}",
                            "--data-urlencode", f"text=[{os.uname().nodename}] {text}"],
                           capture_output=True, text=True, timeout=20)
        return r.returncode == 0 and json.loads(r.stdout).get("ok") is True
    except (OSError, ValueError, KeyError, subprocess.TimeoutExpired):
        return False


def load_state(path):
    try:
        st = json.loads(path.read_text())
    except (OSError, ValueError):
        st = {}
    st.setdefault("episode", None)
    st.setdefault("pending", [])
    st.setdefault("seen", {})
    st.setdefault("first_full", {})
    return st


def save_state(path, state):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=0))
    os.replace(tmp, path)


def send_pending(state, now):
    keep = []
    for item in state["pending"]:
        late = "" if item["at"] == fmt_ts(now) else f" (повтор: первая попытка {item['at'][11:16]} UTC не подтверждена)"
        if not tg_send(item["text"] + late):
            keep.append(item)
            continue
        ep = state["episode"]
        if ep and item.get("ep") == ep["key"]:
            # Часы напоминания — от подтверждённой доставки, не от попытки (Sol р3 п.3).
            ep["last_reminded_at"] = fmt_ts(now)
            if item["text"].startswith("🔴"):
                ep["red_delivered"] = True
    # Недосланную 🔴 текущего эпизода не вытесняем хвостом (Sol р3 п.3).
    reds = [p for p in keep if p["text"].startswith("🔴")]
    rest = [p for p in keep if not p["text"].startswith("🔴")]
    state["pending"] = reds[-PENDING_MAX:] + rest[-max(PENDING_MAX - len(reds), 0):]
    return len(keep)


def _dd(iso):
    return f"{iso[8:10]}.{iso[5:7]}"


def _label(key):
    return "«нет выборок /Ranking»" if key == NO_FETCH else f"«нет снимка {_dd(key[7:])}»"


def evaluate(state, obs, now):
    """Обновляет state (seen, episode) и возвращает список сообщений. obs=None — таблицы есть,
    а успешных выборок /Ranking нет (прогон создаёт таблицы до первой выборки): отсчёт от
    первого такого наблюдения сторожа."""
    seen = state["seen"]
    ep = state["episode"]
    key, text = None, None
    tail = "Смотреть красные раны dag_ingest_clubelo в утренней сводке. #1465"
    if obs is None:
        seen.setdefault(NO_ROWS, fmt_ts(now))
        start = parse_ts(seen[NO_ROWS])
        hours = (now - start).total_seconds() / 3600
        if hours > FETCH_H or ep:
            # Таблица опустела посреди эпизода — не восстановление (Sol р2 п.1): эпизод
            # продолжается, напоминание по его часам.
            key = ep["key"] if ep else NO_FETCH
            text = (f"🔴 ClubElo: DAG включён, таблицы есть, а ни одной успешной выборки /Ranking нет "
                    f"{hours:.0f} ч (с {start:%d.%m %H:%M} UTC). {tail}")
    else:
        seen.pop(NO_ROWS, None)
        fetch_h = (now - obs["last"]).total_seconds() / 3600
        shown_h = (now - obs["first_seen"]).total_seconds() / 3600
        if fetch_h > FETCH_H:
            key = NO_FETCH
            text = (f"🔴 ClubElo: {fetch_h:.0f} ч нет успешной выборки /Ranking (последняя "
                    f"{obs['last']:%d.%m %H:%M} UTC, дата сайта {_dd(obs['date'])}) — сбор стоит у нас, "
                    f"не на сайте. {tail}")
        elif obs["date"] not in state["first_full"] and shown_h > SNAPSHOT_H:
            key = f"nosnap:{obs['date']}"
            text = (f"🔴 ClubElo: дата {_dd(obs['date'])} видна на сайте {shown_h:.0f} ч (первая выборка "
                    f"{obs['first_seen']:%d.%m %H:%M} UTC), а полного снимка нет — клубов {obs['clubs']} "
                    f"из порога {MIN_CLUBS}. {tail}")
    msgs = []
    if key is None:   # здесь obs не None: пустая таблица без эпизода ключа не даёт
        if ep:
            state["pending"] = [p for p in state["pending"] if p.get("ep") != ep["key"]]
            if ep.get("red_delivered"):   # 🔴 не дошла — отбой не шлём (Sol р2 п.2, р3 п.3)
                if ep["key"] == NO_FETCH:
                    what = f"выборки /Ranking идут (последняя {obs['last']:%d.%m %H:%M} UTC)"
                elif obs["date"] == ep["key"][7:] and obs["date"] in state["first_full"]:
                    what = f"снимок даты {_dd(obs['date'])} есть ({obs['clubs']} клубов)"
                else:
                    what = f"на сайте уже дата {_dd(obs['date'])}"
                msgs.append(f"✅ ClubElo: отбой {_label(ep['key'])} — {what} (эпизод с {ep['first'][:16]}Z)")
            state["episode"] = None
        return msgs
    if not (ep and ep.get("key") == key):
        msgs.append(text)
        state["episode"] = {"key": key, "first": fmt_ts(now), "last_reminded_at": fmt_ts(now)}
    elif now - parse_ts(ep["last_reminded_at"]) >= timedelta(hours=REMIND_H):
        msgs.append(f"⏳ ClubElo: продолжается — {text}")
        ep["last_reminded_at"] = fmt_ts(now)
    return msgs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="не слать в Telegram и не писать state")
    ap.add_argument("--state", type=Path, default=STATE_DEFAULT)
    ap.add_argument("--now", help="подмена «сейчас», ISO UTC")
    args = ap.parse_args()

    args.state.parent.mkdir(parents=True, exist_ok=True)
    lock = open(args.state.with_name(args.state.name + ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("clubelo_stall_watch: предыдущий запуск ещё идёт — выхожу")
        return 0

    now = parse_ts(args.now) if args.now else datetime.now(timezone.utc)
    state = load_state(args.state)
    msgs, note, checked = [], "", False
    paused = dag_paused()
    if paused is None:
        note = "metadb unavailable — молчу, эпизод не трогаю"
    elif paused:
        # На паузе молчим совсем: недосланное не досылаем (Sol р1 п.4) и эпизод забываем —
        # после снятия паузы простой, если он есть, даст свежую тревогу (Sol р2 п.2).
        note = "DAG на паузе — молчу" + (f", недосланных снято {len(state['pending'])}" if state["pending"] else "")
        state["pending"] = []
        state["episode"] = None
    else:
        kind, obs = latest_fetch()
        counts = snapshot_counts(now) if kind in ("ok", "no_rows") else None
        if kind in ("ok", "no_rows") and counts is None:
            kind = "error"
        if kind in ("no_table", "error"):
            note = {"no_table": "таблиц снимка/сырья ещё нет — молчу",
                    "error": "Trino не ответил — молчу, эпизод не трогаю"}[kind]
        else:
            note_full(state, counts, now)
            msgs = evaluate(state, obs, now)
            checked = True
            note = ("fetch=none" if obs is None else
                    f"date={obs['date']} last_fetch={fmt_ts(obs['last'])} first_seen={fmt_ts(obs['first_seen'])} "
                    f"clubs={obs['clubs']}") + f" episode={state['episode']['key'] if state['episode'] else 'off'}"
    failed = 0
    if args.dry_run:
        for text in msgs:
            print("DRY:", text)
    else:
        for text in msgs:
            state["pending"].append({"text": text, "at": fmt_ts(now),
                                     "ep": (state["episode"] or {}).get("key")})
        # Досылаем только когда текущее состояние известно (Sol р3 п.4): метабаза и Trino
        # ответили и DAG не на паузе — иначе pending ждёт следующего тика.
        if state["pending"] and checked:
            failed = send_pending(state, now)
        save_state(args.state, state)
    print(f"clubelo_stall_watch: alerts={len(msgs)} {note}"
          + (" dry-run" if args.dry_run else "")
          + (f" send_failed={failed} pending={len(state['pending'])}" if failed or state["pending"] else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
