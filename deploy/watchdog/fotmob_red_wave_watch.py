#!/usr/bin/env python3
"""Сторож красной волны FotMob (#1256 п.1, решение владельца 07.09, гриль §1 п.4).

До него на красную волну dag_ingest_fotmob не было ни одного алерта, кроме строки в
утренней сводке раз в сутки: #1234 нашли через 14 ч 51 мин (25 красных волн), падение
04.09 — через 43,5 ч. Здесь: каждые 15 минут читаем метабазу контура, и на первую
красную волну АКТУАЛКИ (mode=refresh|daily) шлём Telegram тем же ботом, что сводка,
с run_id, первой строкой ошибки и подсказкой отката; вторая подряд — с пометкой;
с третьей — раз в сутки «серия продолжается». Красная волна ИСТОРИИ (mode=backfill)
по решению 2 счёт здоровых суток не обнуляет — сообщение без эскалации.

Режим волны берём из dag_run.conf (pickle, mode лежит открытым текстом; ключ ищем целым
словом, сверка 07.09: 107/107 волн): строка «FotMob wave metrics» в task-логе есть лишь
у волн с 04.09 и только у части. Ошибку ищем в логе УПАВШЕЙ задачи (task_instance):
обычно scrape_fotmob_data, но 12.08 падал validate_data при зелёном скрапере. Логи
читаем grep'ом внутри контейнера (файлы по 35+ тыс. строк, JSON-строка отчёта до
650 КБ) и режем до 300 символов. Без Trino (принцип hourly_state.py).

Дедуп по run_id в state-файле (сначала отправка, потом запись; файл пишется атомарно,
параллельный запуск отсекается flock); «метабаза недоступна» ≠ «красных нет» — при
ошибке docker/psql отправляем отдельное инфраструктурное событие.
Cron: */15 * * * *. Ручной прогон: --dry-run [--state PATH] [--hours N].
"""
import argparse
import fcntl
import json
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

TG_SEND = "/root/.claude/hooks/tg-send.sh"
METADB = "fotmob-airflow-metadb"
SCHEDULER = "fotmob-airflow-scheduler"
DAG_ID = "dag_ingest_fotmob"
SCRAPE_TASK = "scrape_fotmob_data"
AUTO_DELIVER = Path("/root/fotmob-auto-deliver.sh")
STATE_DEFAULT = Path("/root/watchdog/state/fotmob_red_wave_state.json")
LOG_GLOB = ("/opt/airflow/logs/dag_id=dag_ingest_fotmob/run_id={run_id}"
            "/task_id={task}/attempt=*.log")
# Ключ mode — целым словом (не «model»); значение отделено служебными байтами pickle.
MODE_SQL = ("(regexp_match(regexp_replace(encode(conf,'escape'),'[^ -~]+','|','g'),"
            "'(^|[^A-Za-z0-9_])mode[^A-Za-z0-9_].{0,10}?(refresh|backfill|daily)'))[2]")
# Только волны оркестратора: у manual__… conf бывает пустым.
BASE_WHERE = (f"dag_id='{DAG_ID}' AND left(run_id,21)='fotmob_orchestrated__' "
              "AND state IN ('success','failed')")
ACTUAL = ("refresh", "daily")
KEEP_DAYS = 7
ERR_MAX = 300


def psql(sql, timeout=40):
    """(ok, stdout): ok=False — метабаза недоступна или запрос упал."""
    try:
        r = subprocess.run(["docker", "exec", METADB, "psql", "-U", "airflow",
                            "-d", "airflow", "-tAc", sql],
                           capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        psql.last_cause = 'unavailable'
        return False, ""
    except OSError:
        psql.last_cause = 'unknown'
        return False, ""
    psql.last_cause = cause(r.stderr) if r.returncode else 'ok'
    return r.returncode == 0, r.stdout


def parse_waves(out):
    waves = []
    for line in out.splitlines():
        cells = line.split("|")
        if len(cells) != 5:
            continue
        run_id, state, start, end, mode = cells
        waves.append({"run_id": run_id, "state": state, "start": start[:16],
                      "end": end[:16], "mode": mode.strip()})
    return waves


def recent_waves(hours):
    sql = (f"SELECT run_id, state, start_date, end_date, {MODE_SQL} FROM dag_run "
           f"WHERE {BASE_WHERE} AND end_date > now() - interval '{int(hours)} hours' "
           "ORDER BY start_date")
    ok, out = psql(sql)
    return ok, parse_waves(out)


def actual_tail(limit=5):
    """Последние завершённые волны актуалки без окна — для длины серии."""
    sql = (f"WITH w AS (SELECT run_id, state, start_date, end_date, {MODE_SQL} AS mode "
           f"FROM dag_run WHERE {BASE_WHERE}) "
           "SELECT run_id, state, start_date, end_date, mode FROM w "
           "WHERE mode IN ('refresh','daily') OR mode IS NULL "
           f"ORDER BY start_date DESC LIMIT {int(limit)}")
    ok, out = psql(sql)
    return ok, parse_waves(out)


def failed_task(run_id):
    """Задача, уронившая волну: скрапер, если он среди упавших, иначе первая упавшая."""
    ok, out = psql(f"SELECT task_id FROM task_instance WHERE dag_id='{DAG_ID}' "
                   f"AND run_id='{run_id}' AND state='failed' ORDER BY end_date")
    tasks = [t.strip() for t in out.splitlines() if t.strip()] if ok else []
    if not tasks or SCRAPE_TASK in tasks:
        return SCRAPE_TASK
    return tasks[0]


def error_line(run_id):
    """(kind, task, текст ≤300): kind 'runner' — [ERROR] __main__ раннера; 'history' —
    retryable/planned no scopes/no_progress (штатная краснота полосы истории); 'task' —
    первая ошибка в логе иной упавшей задачи; '' — строки ошибки нет."""
    task = failed_task(run_id)
    path = LOG_GLOB.format(run_id=run_id, task=task)
    probes = (("runner", f"grep -m1 -h -o -E '\\[ERROR\\] __main__:.{{0,{ERR_MAX}}}' {path}"),
              ("history", "grep -m1 -h -o -E '(retryable: scope|planned no scopes|no_progress)"
                          f"[^\"]{{0,{ERR_MAX}}}' {path}"),
              # Иная задача: строка исключения «module.SomeError: текст», иначе любая ERROR.
              ("task", f"grep -m1 -h -o -E '^[A-Za-z_.]*(Error|Exception): .{{0,{ERR_MAX}}}' {path}"),
              ("task", f"grep -h -o -E '(ERROR|Error|Exception).{{0,{ERR_MAX}}}' {path} "
                       "| grep -v -E 'Task failed with exception|Failed to execute job"
                       "|Bash command failed'"))
    for kind, cmd in probes:
        try:
            r = subprocess.run(["docker", "exec", SCHEDULER, "bash", "-lc",
                                f"{cmd} 2>/dev/null | head -n1"],
                               capture_output=True, text=True, timeout=60)
        except (subprocess.TimeoutExpired, OSError):
            continue
        text = r.stdout.strip()
        if text:
            text = text[:ERR_MAX]
            if task != SCRAPE_TASK:
                text = f"упала задача {task}: {text}"
            return kind, task, text
    return "", task, f"(строки ошибки в логе {task} нет)"


def rollback_sha():
    try:
        m = re.search(r'^ROLLBACK_SHA="?([0-9a-f]{7,40})', AUTO_DELIVER.read_text(), re.M)
    except OSError:
        m = None
    return m.group(1) if m else "<см. ROLLBACK_SHA в /root/fotmob-auto-deliver.sh>"


def _dir_exists_safe(path):
    try:
        return Path(path).is_dir()
    except OSError:
        return False


def rollback_hint():
    """Откат руками — тем же порядком, что у автомата (rescue_diff, урок 123): стоп-пара,
    ни одного писателя, патч `git diff --binary HEAD` (staged + бинарники), и только при
    удачном патче — checkout, затем проверка HEAD. Выключатель .off уже бегущий автомат не
    останавливает — сначала убедиться, что его нет в процессах."""
    tree = "/opt/fotmob/b6-runtime" if _dir_exists_safe("/opt/fotmob/b6-runtime") else "/root/dpf-fotmob-930-runtime"
    campaign_stop = (
        "/var/lib/dpf/fotmob/history-backfill/state/STOP"
        if _dir_exists_safe("/var/lib/dpf/fotmob/history-backfill/state")
        else "/root/fotmob_history_backfill/state/STOP"
    )
    return ("Перед откатом руками проверить /root/watchdog/state/fotmob-wave-* и хвост "
            "/root/watchdog/fotmob_auto_deliver.log: если автомат уже откатывает — не "
            f"вмешиваться. Откат руками: (1) touch {campaign_stop} и "
            "/root/watchdog/state/fotmob-auto-deliver.off; (2) дождаться, пока пусты "
            "pgrep -f fotmob-auto-deliver.sh, pgrep -f driver.sh и pgrep -f run_fotmob_scraper.py; "
            "если STOP исчез (его снял автомат, шедший в этот момент) — повторить (1) и (2); "
            "(3) одной цепочкой, чтобы откат не пошёл без спасённого патча: "
            f"P=/root/handoffs/fotmob-rescue-$(date -u +%Y%m%dT%H%M%SZ).patch; git -C {tree} diff "
            f"--binary HEAD >> \"$P\" && git -C {tree} checkout -f {rollback_sha()} && "
            f"git -C {tree} rev-parse --short=8 HEAD; патч назвать в отчёте, даже пустой")


def series_len(run_id, tail):
    """Длина непрерывной красной серии актуалки, заканчивающейся этой волной
    (tail — по убыванию start_date). Волны нет в хвосте — считаем первой."""
    ids = [w["run_id"] for w in tail]
    if run_id not in ids:
        return 1
    n = 0
    for w in tail[ids.index(run_id):]:
        if w["state"] != "failed":
            break
        n += 1
    return max(n, 1)


def fmt_span(w):
    return f"{w['start'][8:10]}.{w['start'][5:7]} {w['start'][11:16]}–{w['end'][11:16]} UTC"


def load_state(path):
    try:
        st = json.loads(path.read_text())
    except (OSError, ValueError):
        st = {}
    st.setdefault("alerted", {})
    st.setdefault("series_said", "")
    for key in ("pending", "events", "episodes"):
        st.setdefault(key, {})
    st.setdefault("ticks", [])
    return st


def save_state(path, state):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=0))
    os.replace(tmp, path)


# Пробы исполняются отдельно: отказ metadb не скрывает Trino/S3. Ни одна не пишет данные.
PROBE_CODE = r'''
import os, sys
service = sys.argv[1]
try:
    if service == 'trino':
        import trino
        from trino.auth import BasicAuthentication
        password = os.environ.get('TRINO_PASSWORD')
        connection = trino.dbapi.connect(
            host=os.environ.get('TRINO_HOST', 'trino'),
            port=int(os.environ.get('TRINO_PORT', '8443' if password else '8080')),
            user=os.environ.get('TRINO_USER', 'airflow'),
            http_scheme='https' if password else 'http',
            auth=BasicAuthentication(os.environ.get('TRINO_USER', 'airflow'), password) if password else None,
            verify=False, request_timeout=5, max_attempts=1)
        cursor = connection.cursor()
        cursor.execute('SELECT 1')
        assert cursor.fetchone()[0] == 1
    else:
        import boto3
        from botocore.config import Config
        endpoint = os.environ.get('FOTMOB_RAW_S3_ENDPOINT', 'seaweedfs:8333')
        if '://' not in endpoint:
            endpoint = os.environ.get('FOTMOB_RAW_S3_SCHEME', 'http') + '://' + endpoint
        client = boto3.client('s3', endpoint_url=endpoint,
            aws_access_key_id=os.environ.get('S3_ACCESS_KEY'),
            aws_secret_access_key=os.environ.get('S3_SECRET_KEY'),
            region_name=os.environ.get('FOTMOB_RAW_S3_REGION', 'us-east-1'),
            config=Config(connect_timeout=5, read_timeout=5, retries={'max_attempts': 0}))
        client.list_buckets()
except Exception as exc:
    # Классифицируем внутри контейнера; наружу не попадают URL/пароли/ответы.
    text = (type(exc).__name__ + ' ' + str(exc)).lower()
    if any(x in text for x in ('connectionrefused', 'connection refused', 'timed out',
                               'timeout', 'connectionerror', 'endpointconnection', 'name resolution')):
        print('unavailable')
    elif any(x in text for x in ('accessdenied', 'forbidden', 'unauthorized', 'authentication',
                                 'invalidaccesskey', 'signaturedoesnotmatch', '401', '403',
                                 'trinoquery', 'syntaxerror', 'permission denied')):
        print('query_auth')
    else:
        print('unknown')
    sys.exit(1)
print('ok')
'''


def cause(text):
    value = text.lower()
    if any(s in value for s in ('connectionrefused', 'connection refused', 'timeout',
                                'timed out', 'could not connect', 'no response', 'is not running',
                                'no such container', 'network is unreachable', 'connection reset')):
        return 'unavailable'
    if any(s in value for s in ('authentication', 'permission denied', 'accessdenied',
                                'syntax error', 'does not exist', '401', '403')):
        return 'query_auth'
    return 'unknown'


def infrastructure():
    results = {}
    commands = {
        'metadb': ['docker', 'exec', METADB, 'psql', '-U', 'airflow', '-d', 'airflow', '-tAc', 'SELECT 1'],
        **{s: ['docker', 'exec', SCHEDULER, 'python', '-c', PROBE_CODE, s] for s in ('trino', 's3')},
    }
    for service, command in commands.items():
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=20)
            if result.returncode == 0 and result.stdout.strip() == ('1' if service == 'metadb' else 'ok'):
                results[service] = 'ok'
            else:
                label = result.stdout.strip()
                results[service] = (label if label in ('unavailable', 'query_auth', 'unknown')
                                    else cause(result.stderr) if service == 'metadb' else 'unknown')
        except subprocess.TimeoutExpired:
            results[service] = 'unavailable'
        except OSError:
            results[service] = 'unknown'
    return results


def utc(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(timezone.utc)


def scheduler_daily_date():
    # Variable может быть Fernet-encrypted; SQL val::json здесь неверен.
    code = ("import json; from airflow.models import Variable; "
            "s=Variable.get('fotmob.scheduler.state.v1',default_var='{}',deserialize_json=True); "
            "s=json.loads(s) if isinstance(s,str) else s; "
            "print('WATCH_DAILY='+json.dumps(s.get('daily_date')))")
    try:
        result = subprocess.run(['docker', 'exec', SCHEDULER, 'python', '-c', code],
                                capture_output=True, text=True, timeout=20)
        lines = [line[len('WATCH_DAILY='):] for line in result.stdout.splitlines()
                 if line.startswith('WATCH_DAILY=')]
        if result.returncode or len(lines) != 1:
            return False, None
        value = json.loads(lines[0])
        if value is not None:
            datetime.strptime(value, '%Y-%m-%d')
        return True, value
    except (OSError, subprocess.TimeoutExpired, ValueError, TypeError):
        return False, None


def expected_snapshot(state=None):
    # Открытый эпизод требует состояния owner даже после выхода из окна выборки.
    owner_ids = [key[len('owner:'):] for key in (state or {}).get('episodes', {})
                 if key.startswith('owner:')]
    open_owners = ','.join("'" + run_id.replace("'", "''") + "'" for run_id in owner_ids) or 'NULL'

    # logical_date ребёнка задан явно из logical_date владельца. Это связь конкретных
    # запусков, а не сопоставление «последний owner / последний child».
    sql = """
    SELECT json_build_object(
      'owners', (SELECT coalesce(json_agg(row_to_json(o)), '[]') FROM (
        SELECT d.run_id, d.state, d.execution_date AS logical_date, d.start_date,
               d.end_date, t.state AS trigger_state,
               (SELECT c.run_id FROM dag_run c WHERE c.dag_id='dag_ingest_fotmob'
                 AND left(c.run_id,21)='fotmob_orchestrated__'
                 AND c.execution_date=d.execution_date LIMIT 1) AS child_id
        FROM dag_run d LEFT JOIN task_instance t ON t.dag_id=d.dag_id
          AND t.run_id=d.run_id AND t.task_id='trigger_fotmob_ingest'
        WHERE d.dag_id='dag_orchestrate_fotmob'
          AND (d.execution_date > now()-interval '2 days' OR d.state IN ('running','queued')
               OR d.run_id IN (""" + open_owners + """))
        ORDER BY d.execution_date) o),
      'children', (SELECT coalesce(json_agg(row_to_json(c)), '[]') FROM (
        SELECT run_id, state, start_date, queued_at, end_date, """ + MODE_SQL + """ AS mode
        FROM dag_run WHERE dag_id='dag_ingest_fotmob'
          AND (end_date > now()-interval '2 days' OR state IN ('running','queued'))) c));
    """
    ok, out = psql(sql, timeout=20)
    try:
        snapshot = json.loads(out) if ok else None
        if not isinstance(snapshot, dict) or not all(isinstance(snapshot.get(k), list) for k in ('owners', 'children')):
            return False, {}
        ok, daily_date = scheduler_daily_date()
        snapshot['daily_date'] = daily_date
        return ok, snapshot
    except ValueError:
        return False, {}


def expected_conditions(snapshot, now, state):
    owners, children = snapshot['owners'], snapshot['children']
    conditions = {}
    # Закрытое окно не доказывает восстановление: ждём новый старт child.
    event_id = state.get('episodes', {}).get('owner_missing')
    if event_id:
        event = state['events'][event_id]
        recovered = any((c.get('start_date') or c.get('queued_at')) and
                        utc(c.get('start_date') or c['queued_at']) > utc(event['at'])
                        for c in children)
        if not recovered:
            conditions['owner_missing'] = (event['cause'], event['text'])
    for key, event_id in state.get('episodes', {}).items():
        if not key.startswith('owner:'):
            continue
        event = state['events'][event_id]
        owner = next((o for o in owners if 'owner:' + o['run_id'] == key), None)
        recovered = owner is not None and (
            owner['state'] not in ('running', 'queued') or any(
                c['run_id'] == owner.get('child_id') and
                (c.get('start_date') or c.get('queued_at')) and
                utc(c.get('start_date') or c['queued_at']) > utc(event['at'])
                for c in children))
        if not recovered:
            conditions[key] = (event['cause'], event['text'])
    active = [c for c in children if c['state'] in ('running', 'queued')]
    for child in active:
        started = child.get('queued_at') or child.get('start_date')
        if started and now - utc(started) > timedelta(hours=16, minutes=30):
            conditions['child:' + child['run_id']] = ('wave_overdue',
                f"волна не завершилась: {child['run_id']} state={child['state']} (>16ч30мин)")
    # Фон до 11:45, дневная полоса 14–19; child не обязан рождаться на каждом тике.
    minute = now.hour * 60 + now.minute
    daily_done = snapshot.get('daily_date') == now.date().isoformat()
    eligible = minute < 705 or (840 <= minute < 1140 and not daily_done)
    last_failure = None
    orchestrated = sorted((c for c in children if c['run_id'].startswith('fotmob_orchestrated__')),
                          key=lambda c: c.get('start_date') or c.get('queued_at') or '')
    for child in orchestrated:
        if child['state'] == 'failed' and child.get('end_date'):
            last_failure = utc(child['end_date'])
        elif child['state'] == 'success':
            last_failure = None
    backoff = last_failure is not None and now < last_failure + timedelta(minutes=30)
    if not eligible or active or backoff:
        return conditions
    window_start = now.replace(hour=0 if minute < 705 else 14, minute=0, second=0, microsecond=0)
    # Не считаем штатный backoff частью допустимого опоздания старта.
    ended = [utc(c['end_date']) for c in children if c.get('end_date')]
    if last_failure is not None:
        ended.append(last_failure + timedelta(minutes=30))
    # Повторные падения owner до trigger не являются активностью child.
    baseline = max([window_start] + ended)
    # Запущенный owner может застрять до trigger, не порождая ребёнка. queued тоже виден.
    for owner in owners:
        if owner['state'] not in ('running', 'queued'):
            continue
        started = utc(owner.get('start_date') or owner['logical_date'])
        if 'owner_missing' not in conditions and now - max(
                started, window_start, max(ended, default=window_start)) > timedelta(minutes=30):
            conditions['owner:' + owner['run_id']] = ('wave_missing',
                f"ожидаемая волна не стартовала: owner {owner['run_id']} удерживает слот без активного child (>30мин)")
    # Свежий owner не сбрасывает простой child; конкретный зависший owner уже
    # описывает тот же простой, поэтому вторую тревогу на этом тике не создаём.
    if not any(key.startswith('owner:') for key in conditions) and now - baseline > timedelta(minutes=30):
        conditions['owner_missing'] = ('wave_missing', 'ожидаемая волна не стартовала: owner dag_orchestrate_fotmob (>30мин)')
    return conditions


def queue_event(state, key, text, label, now, **extra):
    if key in state['events'] or key in state['pending']:
        return
    event = dict(text=text, cause=label, at=now.isoformat(), **extra)
    state['events'][key] = event
    state['pending'][key] = event.copy()


def observe_conditions(state, conditions, now, known):
    episodes = state.setdefault('episodes', {})
    tick = state.get('last_tick')
    for key, event_id in list(episodes.items()):
        if key not in conditions and key.split(':')[0] in known:
            event = state['events'][event_id]
            event['resolved_at'] = now.isoformat()
            event['next_tick_recovery'] = event.get('at') == tick
            # Отсутствие вмешательства подтверждает лид в журнале: intervention=false.
            # Без этой оценки сводка не выдаёт неподтверждённый ноль.
            del episodes[key]
    for key, (label, text) in conditions.items():
        if key not in episodes:
            event_id = key + ':' + now.isoformat()
            episodes[key] = event_id
            queue_event(state, event_id, f'🔴 FotMob: {text}. Класс причины: {label}', label,
                        now, infrastructure=key.startswith('infra:'), condition=key)
    state['last_tick'] = now.isoformat()


def deliver(state, now, dry_run=False, state_path=None):
    for key, event in list(state['pending'].items()):
        if dry_run:
            print('DRY:', event['text'])
            continue
        try:
            result = subprocess.run([TG_SEND, event['text']], timeout=30,
                                    env={**os.environ, 'TG_SEND_STRICT': '1'})
            if result.returncode != 0:
                continue
        except (subprocess.TimeoutExpired, OSError):
            continue
        state['events'][key]['delivered_at'] = now.isoformat()
        if 'wave' in event:
            state['alerted'][key] = event['wave']
        if event.get('series_day'):
            state['series_said'] = event['series_day']
        del state['pending'][key]
        if state_path is not None:
            save_state(state_path, state)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="не слать в Telegram и не менять state")
    ap.add_argument("--state", type=Path, default=STATE_DEFAULT)
    ap.add_argument("--hours", type=float, default=24, help="окно завершённых волн")
    args = ap.parse_args()

    args.state.parent.mkdir(parents=True, exist_ok=True)
    lock = open(args.state.with_name(args.state.name + ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("fotmob_red_wave_watch: предыдущий запуск ещё идёт — выхожу")
        return 0

    state = load_state(args.state)
    now = datetime.now(timezone.utc)
    today = now.strftime("%Y-%m-%d")
    probes = infrastructure()
    conditions = {'infra:' + service: (service + ':' + label, service + ' — ' + label)
                  for service, label in probes.items() if label != 'ok'}
    recent, tail = [], []
    known = {'infra'}
    observation_ok = False
    if probes['metadb'] == 'ok':
        ok1, recent = recent_waves(args.hours)
        query_cause = getattr(psql, 'last_cause', 'unknown') if not ok1 else 'unknown'
        ok2, tail = actual_tail()
        if not ok2:
            query_cause = getattr(psql, 'last_cause', 'unknown')
        ok3, snapshot = expected_snapshot(state)
        if not ok3:
            query_cause = getattr(psql, 'last_cause', 'unknown')
        observation_ok = ok1 and ok2 and ok3
        if query_cause not in ('unavailable', 'query_auth', 'unknown'):
            query_cause = 'unknown'
        if observation_ok:
            conditions.update(expected_conditions(snapshot, now, state))
            known.update(('owner_missing', 'owner', 'child'))
        else:
            conditions['infra:metadb'] = ('metadb:' + query_cause, 'metadb — ошибка запроса наблюдения')
            recent, tail = [], []
    observe_conditions(state, conditions, now, known)
    msgs, red = [], []
    for w in recent:
        if w["state"] != "failed" or w["run_id"] in state["alerted"] or w["run_id"] in state["pending"]:
            continue
        kind, task, err = error_line(w["run_id"])
        mode = w["mode"] or "?"
        before = len(msgs)
        series_day = ""
        if w["mode"] == "backfill":
            text = (f"ℹ️ FotMob: красная волна истории {w['run_id']} (mode=backfill, "
                    f"{fmt_span(w)}): {err}. Счёт здоровых суток не обнуляет (решение 07.09), "
                    "нужна issue.")
            if kind == "runner":
                text += " ⚠️ ошибка раннера, не E4/retryable."
            msgs.append(text)
            red.append(("history", w["run_id"][21:29]))
        else:
            n = series_len(w["run_id"], tail)
            red.append((f"actual#{n}", w["run_id"][21:29]))
            if n >= 3:
                if state["series_said"] != today and not any(
                        e.get("series_day") == today for e in state["pending"].values()):
                    msgs.append(f"🔴 FotMob: серия красных волн актуалки продолжается "
                                f"({n} подряд, последняя {w['run_id']} {fmt_span(w)}): {err}. "
                                f"{rollback_hint()}")
                    series_day = today
            else:
                head = "‼️ вторая подряд. " if n == 2 else ""
                modenote = " (режим не определён)" if not w["mode"] else ""
                msgs.append(f"🔴 FotMob: {head}красная волна актуалки {w['run_id']} mode={mode}"
                            f"{modenote} ({fmt_span(w)}). Ошибка: {err}. {rollback_hint()}")
        wave = {"kind": "history" if w["mode"] == "backfill" else "actual",
                "mode": mode, "task": task, "at": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
        if len(msgs) > before:
            service = 'trino' if 'trino' in err.lower() else 's3' if 's3' in err.lower() else 'wave'
            label = service + ':' + cause(err)
            queue_event(state, w['run_id'], msgs[-1] + f" Класс причины: {label}",
                        label, now, wave=wave, series_day=series_day)
        else:
            # Подавление серии — отдельный факт, не подтверждение доставки.
            state['alerted'][w['run_id']] = dict(wave, suppressed=True)

    # Очередь переживает остановку процесса даже посреди отправок; каждый успех
    # сохраняется отдельно, чтобы после перезапуска повторять только остаток.
    if not args.dry_run:
        save_state(args.state, state)
    deliver(state, now, args.dry_run, args.state)
    if not args.dry_run:
        cutoff = (now - timedelta(days=KEEP_DAYS + 1)).isoformat()
        state['ticks'] = [t for t in state['ticks'] if t['at'] >= cutoff]
        state['ticks'].append({'at': now.isoformat(), 'complete': observation_ok})
        state['alerted'] = {k: v for k, v in state['alerted'].items()
                            if utc(v['at']) >= now - timedelta(days=KEEP_DAYS)}
        active_ids = set(state['episodes'].values()) | set(state['pending'])
        state['events'] = {k: v for k, v in state['events'].items()
                           if v['at'] >= cutoff or k in active_ids}
        save_state(args.state, state)
    print(f"fotmob_red_wave_watch: pending={len(state['pending'])} red={red}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
