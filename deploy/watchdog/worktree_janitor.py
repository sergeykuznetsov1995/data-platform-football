#!/usr/bin/env python3
"""Уборщик отработавших git-worktree в /root и .local/worktrees каноники.

Снимает рабочие копии data-platform-football, которые уже ни за что не держатся:
ветка влита в origin/master, дерево чистое, копию никто не читает. Ветки НЕ удаляет —
код остаётся в канонике и на origin.

Два режима:
  * ПЛАНОВЫЙ (cron 0 6 * * *) — обходит все копии; страховочная сеть для мержей,
    сделанных мимо этой машины (веб GitHub, соседняя сессия, Codex).
  * ТОЧЕЧНЫЙ (`--path <зарегистрированная копия>`) — проверить и снять ОДНУ копию немедленно.
    Простой не проверяется: раз позвали явно сразу после мержа, ждать нечего.
    Отсюда его вызывает шаг 8 скилла `merge`.

Запуск: python3 worktree_janitor.py [--dry-run] [--verbose] [--path PATH]

ЗАЧЕМ. Мерж PR на GitHub не удаляет локальный каталог на VM — GitHub про него не знает,
а `git worktree` сам за собой не убирает (уборка 10.08.2026: 245 → 89 каталогов).

===================== ПОЧЕМУ ТАК ОСТОРОЖНО =====================
Ревизия 2 (10.08.2026) — по итогам адверсариального аудита, который нашёл 16 способов
сломать работу ПАРАЛЛЕЛЬНЫХ сессий. Все проверены экспериментом, не рассуждением.
Ниже — что именно чинит каждый предохранитель; НЕ УПРОЩАТЬ, не разобравшись.

 1. ПРОСТОЙ СЧИТАЕТСЯ НЕ ПО mtime КАТАЛОГА. У linked worktree `.git` — файл, а метаданные
    лежат в канонике (.git/worktrees/<имя>/). Правки в подкаталогах (dags/…) mtime самого
    каталога НЕ меняют: активная 5 дней копия выглядела «остывшей». Считаем максимум из
    mtime каталога, index, HEAD, logs/HEAD и даты последнего коммита.
 2. ЧИСТОТА — ЭТО НЕ `status --porcelain`. Он не видит игнорируемое: `.env` с секретами,
    `proxys.txt`, `state/`, `logs/`, `data/`, `.venv/`, выгрузки `*.csv`. Всё это НЕ
    восстановимо из git. Отдельно смотрим `--ignored=matching` и отказываем, если там
    есть что-то кроме заведомого мусора (кэши).
 3. ГОТОВНОСТЬ ≠ ОТСУТСТВИЕ ОПЕРАЦИИ. При паузе интерактивного rebase (`break`) или
    после `merge`/`cherry-pick` без конфликта `status --porcelain` пуст, а операция идёт.
    Проверяем rebase-merge / rebase-apply / MERGE_HEAD / CHERRY_PICK_HEAD / REVERT_HEAD /
    BISECT_LOG.
 4. ЗАЯВКА КОНТЕЙНЕРА ЖИВЁТ ДОЛЬШЕ КОНТЕЙНЕРА. При `compose down` → `up` контейнер на
    минуты исчезает, и мгновенный снимок docker перестаёт защищать прод-дерево. Ведём
    кэш заявок (маунты + compose working_dir) и считаем их действующими ещё CLAIM_TTL_DAYS.
 5. НЕ ТРОГАЕМ ОБЩИЙ FETCH_HEAD. `git fetch origin` перезаписывает .git/FETCH_HEAD
    каноники — сессия, сделавшая `fetch origin pull/N/head`, получила бы чужой коммит из
    `checkout FETCH_HEAD`. Тянем явный refspec с --no-write-fetch-head.
 6. НЕ ТРОГАЕМ ЧУЖОЙ ИНДЕКС. `git status` пишет index.lock и роняет параллельный
    `git add` соседней сессии. Везде --no-optional-locks.
 7. СНЯТИЕ АТОМАРНО. `git worktree remove` удаляет дерево рекурсивно: запись соседней
    сессии в этот момент оставляла полуудалённый каталог, который уже не worktree.
    Вместо этого мгновенно переименовываем каталог в корзину и точечно убираем его
    admin-каталог. Глобальный `git worktree prune` НЕ зовём вовсе — он бьёт по всему
    репозиторию и убивал чужую копию, временно переехавшую (`mv` + `worktree repair`).
 8. REFLOG НЕ ТЕРЯЕМ. У detached-копии per-worktree reflog — единственная ссылка на
    коммиты, сделанные и откаченные в ней. Перед снятием вешаем на такие коммиты
    хранители refs/janitor/… и пишем reflog в лог.
 9. «НЕ СМОГ ПРОВЕРИТЬ» = «НЕ ТРОГАТЬ». Сбой git fetch, docker или чтения /proc отменяет
    ВЕСЬ прогон, а не превращается в пустое множество улик.
10. КОРЗИНА, А НЕ УДАЛЕНИЕ. Снятое лежит в TRASH ещё TRASH_KEEP_DAYS дней.
"""
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone

CANON = "/root/data-platform-football"
LOG = "/root/watchdog/worktree_janitor.log"
REFLOG_LOG = "/root/watchdog/removed-worktrees.log"
STATE_DIR = "/root/watchdog/state"
CLAIMS_FILE = os.path.join(STATE_DIR, "janitor-claims.json")
TRASH = "/root/.janitor-trash"
TG_SEND = "/root/.claude/hooks/tg-send.sh"

# Простой в ПЛАНОВОМ режиме намеренно большой: барьер 1 не видит агентскую сессию
# (её команды живут секунду, между ними в каталоге нет процессов), а из git-команд
# отметку простоя обновляет только та, что трогает индекс (`git status`). Сессия,
# работающая в копии на чтение, невидима — единственная защита от неё — длинный простой.
# Быстрый путь уборки не здесь, а в точечном режиме из скилла merge: там сносит та же
# сессия, что только что смержила, и гонки нет в принципе.
MIN_IDLE_DAYS = 14
CLAIM_TTL_DAYS = 14    # столько заявка контейнера действует после его исчезновения
TRASH_KEEP_DAYS = 7

# Файл-метка в копии: «не трогать никогда». Способ для сессии/человека закрепить каталог
# без правки этого скрипта. Альтернатива — штатный `git worktree lock`.
KEEP_MARKER = ".janitor-keep"

# Никогда не снимать, что бы ни показали барьеры.
PROTECTED = {
    "data-platform-football",    # канонический клон — владелец .git всех worktree
    "dpf-whoscored-merge",       # главный прод-стек (airflow/superset/trino/keycloak)
    "base-tree",                 # целевое дерево data-platform (#2882 /opt/data-platform/base-tree)
    "dpf-fotmob-930-runtime",    # правка дерева = мгновенный деплой FotMob
    "b6-runtime",                # целевое дерево FotMob (#2882 /opt/fotmob/b6-runtime)
    "dpf-whoscored-engine29",    # working_dir общего flaresolverr
    "runtime-91639",             # sofascore_proxy_filter
    "dpf-release-0dff30f3",      # контур SofaScore
}

# Игнорируемое, потеря которого не страшна. Всё прочее игнорируемое = стоп.
# ВНИМАНИЕ: git печатает такие записи С ПУТЁМ (`dags/__pycache__/`), поэтому сверяем
# ПОСЛЕДНИЙ компонент пути, а не начало строки — иначе кэши в подпапках выглядят
# ценностями и уборщик не снимает вообще ничего.
# Состав списка собран по ФАКТУ: объединение `status --ignored` по всем копиям каноники
# (10.08.2026). Всё, что не попало сюда, считается ценностью и останавливает снятие —
# по факту это .env / .env.* / proxys.txt / logs/ / session.log / отчёты *.json / docs/.
JUNK_COMPONENTS = {
    "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".superpowers",
    "node_modules", ".ipynb_checkpoints", "dbt_packages", ".coverage", ".DS_Store",
}
JUNK_SUFFIXES = (".pyc", ".pyo")


def is_junk_ignored(entry):
    """Мусор, если ЛЮБОЙ компонент пути — известный кэш.

    git печатает записи с путём и иногда разворачивает содержимое кэша целиком
    (`.ruff_cache/CACHEDIR.TAG`), поэтому проверять только последний компонент мало.
    """
    parts = [p for p in entry.strip("/").split("/") if p]
    if any(p in JUNK_COMPONENTS for p in parts):
        return True
    return bool(parts) and parts[-1].endswith(JUNK_SUFFIXES)

# Маркеры незавершённых git-операций.
INPROGRESS = ("rebase-merge", "rebase-apply", "MERGE_HEAD", "CHERRY_PICK_HEAD",
              "REVERT_HEAD", "BISECT_LOG")

# Флаги разбираются вручную; незнакомый флаг — отказ ДО любых действий (#1768:
# раньше `--help` молча запускал плановую уборку).
if "--help" in sys.argv[1:] or "-h" in sys.argv[1:]:
    print(__doc__.split("===")[0].rstrip())
    sys.exit(0)
_args = sys.argv[1:]
_i = 0
while _i < len(_args):
    if _args[_i] == "--path":
        _i += 1
    elif _args[_i] not in ("--dry-run", "--verbose"):
        print(f"ОШИБКА: неизвестный аргумент {_args[_i]!r}; справка — --help")
        sys.exit(2)
    _i += 1

DRY = "--dry-run" in sys.argv
VERBOSE = "--verbose" in sys.argv
TARGET = None
if "--path" in sys.argv:
    i = sys.argv.index("--path")
    if i + 1 >= len(sys.argv):
        print("ОШИБКА: --path без значения")
        sys.exit(2)
    TARGET = os.path.realpath(sys.argv[i + 1].rstrip("/"))


def log(msg):
    line = f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {msg}"
    print(line, flush=True)
    try:
        with open(LOG, "a") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


def run(cmd, cwd=None, timeout=60):
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout + p.stderr).strip()
    except Exception as exc:  # noqa: BLE001
        return 1, f"EXC {exc}"


def git(args, timeout=60):
    """git с запретом писать в чужой индекс (--no-optional-locks)."""
    return run(["git", "--no-optional-locks"] + args, timeout=timeout)


def git_wt(path, args, timeout=60):
    """Read-only git для рабочей копии с учётом чужого владельца."""
    return git(["-c", f"safe.directory={path}", "-C", path] + args, timeout=timeout)


def top(path):
    """/root/foo/bar/baz -> /root/foo (каталог первого уровня под /root)."""
    parts = path.strip("/").split("/")
    return "/" + "/".join(parts[:2]) if len(parts) >= 2 else path


def supported_worktree_path(path):
    path = os.path.normpath(path)
    if path.startswith("/root/") and path.count("/") == 2:
        return True
    nested_root = os.path.join(CANON, ".local", "worktrees")
    return path.startswith(nested_root + "/")


def covers_path(path, claims):
    return any(claim == path or claim.startswith(path + "/") for claim in claims)


def mount_covers_path(path, claims):
    return any(claim == path or claim.startswith(path + "/") or path.startswith(claim + "/")
               for claim in claims)


# ---------------- сбор улик ----------------

def busy_paths():
    """Барьер 1. При сбое чтения /proc возвращает None => прогон отменяется."""
    busy = set()
    for pat in ("cwd", "exe", "root", "fd"):
        rc, out = run(["bash", "-c", f"ls -l /proc/*/{pat} 2>/dev/null"], timeout=120)
        if rc != 0 and out.startswith("EXC"):
            return None
        for m in re.finditer(r"/root/[^\s/]+(?:/[^\s/]+)*", out):
            busy.add(m.group(0))
            if top(m.group(0)) != CANON:
                busy.add(top(m.group(0)))
    rc, out = run(["tmux", "list-panes", "-a", "-F", "#{pane_current_path}"])
    if rc == 0:
        for line in out.splitlines():
            if line.startswith("/root/"):
                busy.add(line.strip())
                if top(line.strip()) != CANON:
                    busy.add(top(line.strip()))
    return busy


def docker_claims():
    """Барьеры 2-3 + кэш заявок (пункт 4 в шапке)."""
    rc, names = run(["docker", "ps", "-a", "--format", "{{.Names}}"])
    if rc != 0:
        return None
    seen = set()
    for name in names.splitlines():
        name = name.strip()
        if not name:
            continue
        rc, out = run(["docker", "inspect", name, "--format",
                       '{{range .Mounts}}{{.Source}}\n{{end}}'
                       '@@{{index .Config.Labels "com.docker.compose.project.working_dir"}}'])
        if rc != 0:
            continue
        body, _, wd = out.partition("@@")
        for src in body.splitlines() + [wd]:
            src = src.strip()
            if src.startswith("/root/"):
                seen.add(src)
                if top(src) != CANON:
                    seen.add(top(src))

    os.makedirs(STATE_DIR, exist_ok=True)
    try:
        with open(CLAIMS_FILE) as fh:
            claims = json.load(fh)
    except (OSError, ValueError):
        claims = {}
    now = time.time()
    for p in seen:
        claims[p] = now
    claims = {p: t for p, t in claims.items() if now - t < CLAIM_TTL_DAYS * 86400}
    try:
        with open(CLAIMS_FILE, "w") as fh:
            json.dump(claims, fh, indent=1)
    except OSError:
        pass
    return set(claims)


def referenced_names():
    """Барьер 4: пути и их предки, упомянутые в файлах запуска (глубина до 4)."""
    rc, out = run(["bash", "-c",
                   r"find /root -mindepth 2 -maxdepth 4 \( -name '*.yaml' -o -name '*.yml' "
                   r"-o -name '*.sh' -o -name '*.service' -o -name '*.conf' -o -name '*.py' \) "
                   r"-not -path '*/.git/*' -not -path '*/node_modules/*' "
                   r"-not -path '*/site-packages/*' -not -path '*/.venv/*' "
                   r"-not -path '*/__pycache__/*' -print0 2>/dev/null "
                   r"| xargs -0 grep -ohE '/root/[a-zA-Z0-9._-]+(?:/[a-zA-Z0-9._-]+)*' 2>/dev/null"], timeout=600)
    if rc != 0 and out.startswith("EXC"):
        return None
    refs = set()
    for line in out.splitlines():
        parts = line.strip().removeprefix("/root/").split("/")
        for i in range(1, len(parts) + 1):
            refs.add("/".join(parts[:i]))
    return refs


# ---------------- признаки жизни копии ----------------

def admin_dir(path):
    """Каталог метаданных linked worktree, из .git-файла копии."""
    dotgit = os.path.join(path, ".git")
    try:
        with open(dotgit) as fh:
            data = fh.read().strip()
    except OSError:
        return None
    if data.startswith("gitdir:"):
        return data.split(":", 1)[1].strip()
    return None


def idle_days(path, admin):
    """Простой = сколько прошло с САМОГО СВЕЖЕГО признака РАБОТЫ В КОПИИ (пункт 1).

    Берём только отметки файловой системы: mtime каталога и метаданных worktree
    (index/HEAD/logs/HEAD/ORIG_HEAD в канонике) — git трогает их при каждой команде
    в этой копии. ДАТУ КОММИТА сюда включать НЕЛЬЗЯ: у только что смёрженной ветки она
    сегодняшняя, и копия, ради которой всё затевалось, выглядела бы вечно «активной».
    Сам уборщик отметки не сбивает — все его git-вызовы идут с --no-optional-locks.
    """
    stamps = []
    try:
        stamps.append(os.stat(path).st_mtime)
    except OSError:
        return 0.0
    if admin and os.path.isdir(admin):
        for rel in ("", "index", "HEAD", "logs/HEAD", "ORIG_HEAD"):
            f = os.path.join(admin, rel) if rel else admin
            try:
                stamps.append(os.stat(f).st_mtime)
            except OSError:
                pass
    return (time.time() - max(stamps)) / 86400


def inprogress_op(path):
    for marker in INPROGRESS:
        rc, out = git_wt(path, ["rev-parse", "--git-path", marker])
        if rc != 0:
            continue
        p = out.strip()
        if p and not os.path.isabs(p):
            p = os.path.join(path, p)
        if p and os.path.exists(p):
            return marker
    return None


def precious_ignored(path):
    """Игнорируемые git-ом ценности: .env, state/, logs/, *.csv, .venv (пункт 2)."""
    rc, out = git_wt(path, ["status", "--porcelain", "--ignored=matching"])
    if rc != 0:
        return ["<не удалось прочитать статус>"]
    items = [ln[3:].strip() for ln in out.splitlines() if ln.startswith("!!")]
    return [i for i in items if not is_junk_ignored(i)]


def save_reflog(path, name, admin):
    """Хранители для коммитов, живущих только в reflog копии (пункт 8)."""
    rc, out = git_wt(path, ["reflog", "--no-abbrev", "--format=%H %gd %gs", "-n", "50"])
    if rc != 0 or not out.strip():
        return 0
    saved = 0
    seen = set()
    for line in out.splitlines():
        sha = line.split(" ", 1)[0].strip()
        if len(sha) != 40 or sha in seen:
            continue
        seen.add(sha)
        rc2, _ = git(["-C", CANON, "merge-base", "--is-ancestor", sha, "origin/master"])
        if rc2 == 0:
            continue  # уже в master — терять нечего
        if not DRY:
            git(["-C", CANON, "update-ref", f"refs/janitor/{name}/{sha[:12]}", sha])
        saved += 1
    if out.strip():
        try:
            with open(REFLOG_LOG, "a") as fh:
                fh.write(f"\n=== {datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ} {name} "
                         f"(admin={admin}) ===\n{out}\n")
        except OSError:
            pass
    return saved


def purge_trash():
    if not os.path.isdir(TRASH):
        return
    now = time.time()
    for n in os.listdir(TRASH):
        p = os.path.join(TRASH, n)
        try:
            if now - os.stat(p).st_mtime > TRASH_KEEP_DAYS * 86400:
                # В корзине и каталоги копий, и файлы *.RESTORE.txt: rmtree файлы не
                # удаляет, а ignore_errors глушил отказ — лог врал «удалён» (#1768).
                if os.path.isdir(p) and not os.path.islink(p):
                    shutil.rmtree(p, ignore_errors=True)
                else:
                    try:
                        os.remove(p)
                    except OSError:
                        pass
                if os.path.lexists(p):
                    log(f"корзина: НЕ удалён {n} — отказ удаления")
                else:
                    log(f"корзина: удалён {n} (старше {TRASH_KEEP_DAYS} дн)")
        except OSError:
            pass


def detach_worktree(path, name, admin):
    """Атомарное снятие: мгновенный rename в корзину + точечная уборка метаданных.

    Глобальный `git worktree prune` НЕ зовём — он бьёт по чужим записям (пункт 7).

    Метаданные worktree НЕ удаляем, а переносим рядом с копией (`<dest>.gitmeta`):
    удаление делало возврат невозможным — `git worktree repair` падал с «.git file does
    not reference a repository», а `git worktree add` отказывался («already exists»).
    Перенос симметричен: вернуть = положить обе части на место.
    """
    os.makedirs(TRASH, exist_ok=True)
    path_key = hashlib.sha256(path.encode()).hexdigest()[:8]
    dest = os.path.join(TRASH, f"{name}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{path_key}")
    try:
        os.rename(path, dest)          # атомарно, в пределах одной ФС
    except OSError as exc:
        return False, f"rename не прошёл: {exc}"
    meta_saved = None
    if admin and os.path.isdir(admin):
        meta_saved = dest + ".gitmeta"
        try:
            shutil.move(admin, meta_saved)
        except (OSError, shutil.Error):
            shutil.rmtree(admin, ignore_errors=True)
            meta_saved = None
    try:
        with open(dest + ".RESTORE.txt", "w") as fh:
            fh.write(
                f"Копия {name} снята уборщиком {datetime.now(timezone.utc):%Y-%m-%d %H:%M}Z.\n"
                f"Ветка и коммиты целы — снят только рабочий каталог.\n\n"
                f"ВЕРНУТЬ КАК БЫЛО:\n"
                f"  mv {dest} {path}\n"
                + (f"  mv {meta_saved} {admin}\n" if meta_saved else
                   f"  git -C {CANON} worktree add {path} <ветка>   # метаданные не сохранились\n")
                + f"\nПроверить: git -C {path} status\n"
                f"Через {TRASH_KEEP_DAYS} дней содержимое корзины удаляется автоматически.\n")
    except OSError:
        pass
    return True, dest


# ---------------- основной проход ----------------

def main():
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    log(f"=== старт{' (DRY-RUN)' if DRY else ''}{' --path ' + TARGET if TARGET else ''} ===")

    if not os.path.isdir(os.path.join(CANON, ".git")):
        log(f"ОТМЕНА: канонический клон {CANON} не найден")
        return 1

    if not DRY:
        purge_trash()

    # Свежий origin/master, НЕ трогая общий FETCH_HEAD (пункт 5).
    rc, out = run(["git", "-C", CANON, "fetch", "origin",
                   "+refs/heads/master:refs/remotes/origin/master",
                   "--no-write-fetch-head"], timeout=300)
    if rc != 0:
        log(f"ОТМЕНА: git fetch не прошёл — {out[:200]}")
        return 1

    claims = docker_claims()
    if claims is None:
        log("ОТМЕНА: docker недоступен, барьеры 2-3 непроверяемы")
        return 1
    busy = busy_paths()
    if busy is None:
        log("ОТМЕНА: не удалось прочитать /proc, барьер 1 непроверяем")
        return 1
    refs = referenced_names()
    if refs is None:
        log("ОТМЕНА: не удалось просканировать файлы запуска, барьер 4 непроверяем")
        return 1
    log(f"улики: заявок docker={len(claims)} занято процессами={len(busy)} "
        f"упомянуто в конфигах={len(refs)}")

    rc, out = git(["-C", CANON, "worktree", "list", "--porcelain"])
    if rc != 0:
        log(f"ОТМЕНА: worktree list не прошёл — {out[:200]}")
        return 1
    # Разбираем porcelain-вывод блоками: путь + признак locked (git worktree lock).
    paths, locked_paths, cur = [], set(), None
    for ln in out.splitlines():
        if ln.startswith("worktree "):
            cur = ln[len("worktree "):]
            paths.append(cur)
        elif ln.startswith("locked") and cur:
            locked_paths.add(cur)
        elif not ln.strip():
            cur = None

    if TARGET:
        paths = [p for p in paths if os.path.realpath(p) == TARGET]
        if not paths:
            log(f"ОТМЕНА: {TARGET} не зарегистрирован как worktree каноника")
            return 1

    removed, kept, failed = [], [], []

    for path in paths:
        name = os.path.basename(path)
        if os.path.realpath(path) == os.path.realpath(CANON):
            continue
        if not supported_worktree_path(path):
            continue  # чужие копии в /tmp и нештатные nested roots — не наше дело
        if not os.path.isdir(path):
            continue
        if name in PROTECTED:
            kept.append((name, "в списке PROTECTED"))
            continue
        if os.path.exists(os.path.join(path, KEEP_MARKER)):
            kept.append((name, f"стоит метка {KEEP_MARKER}"))
            continue
        if path in locked_paths:
            kept.append((name, "копия закреплена через git worktree lock"))
            continue
        if covers_path(path, busy):
            kept.append((name, "барьер 1: занята процессом/tmux"))
            continue
        if mount_covers_path(path, claims):
            kept.append((name, "барьер 2-3: заявлена контейнером (или заявка ещё действует)"))
            continue
        relative_path = path.removeprefix("/root/")
        if name in refs or relative_path in refs:
            kept.append((name, "барьер 4: упомянута в файлах запуска"))
            continue

        admin = admin_dir(path)

        op = inprogress_op(path)
        if op:
            kept.append((name, f"незавершённая git-операция ({op})"))
            continue

        rc, dirty = git_wt(path, ["status", "--porcelain"])
        if rc != 0:
            kept.append((name, f"git status не прошёл: {dirty[:60]}"))
            continue
        if dirty:
            kept.append((name, f"несохранённая работа ({len(dirty.splitlines())} строк)"))
            continue

        prec = precious_ignored(path)
        if prec:
            kept.append((name, f"игнорируемые git-ом ценности ({len(prec)}): "
                               f"{', '.join(prec[:4])}"))
            continue

        if not TARGET:
            idle = idle_days(path, admin)
            if idle < MIN_IDLE_DAYS:
                kept.append((name, f"работали недавно (простой {idle:.1f} дн < {MIN_IDLE_DAYS})"))
                continue

        rc, head = git_wt(path, ["rev-parse", "HEAD"])
        if rc != 0:
            kept.append((name, "не удалось прочитать HEAD"))
            continue
        rc, _ = git(["-C", CANON, "merge-base", "--is-ancestor", head.strip(),
                     "origin/master"])
        if rc != 0:
            kept.append((name, "ветка НЕ влита в origin/master"))
            continue

        if DRY:
            removed.append(name)
            log(f"[dry-run] снял бы {name}")
            continue

        keepers = save_reflog(path, name, admin)
        ok, info = detach_worktree(path, name, admin)
        if ok:
            removed.append(name)
            log(f"снято {name} -> {info}" + (f"; хранителей reflog: {keepers}" if keepers else ""))
        else:
            failed.append((name, info))
            log(f"ОШИБКА снятия {name}: {info}")

    if VERBOSE:
        for name, why in kept:
            log(f"  оставлено {name}: {why}")

    log(f"ИТОГ: снято={len(removed)} оставлено={len(kept)} ошибок={len(failed)}")
    if kept:
        def _bucket(reason: str) -> str:
            if reason.startswith("работали недавно"):
                return "работали недавно"
            if reason.startswith("несохранённая работа"):
                return "несохранённая работа"
            if reason.startswith("игнорируемые git-ом ценности"):
                return "игнорируемые ценности"
            if reason.startswith("барьер "):
                return reason.split(":", 1)[0]
            if reason.startswith("git status не прошёл"):
                return "ошибка git status"
            return reason.split("(", 1)[0].strip()

        counts = Counter(_bucket(why) for _, why in kept)
        summary = ", ".join(f"{k}={v}" for k, v in counts.most_common())
        log(f"причины остатка: {summary}")

    if (removed or failed) and not TARGET and not DRY:
        msg = (f"Уборщик worktree: снято {len(removed)}, оставлено {len(kept)}"
               + (f", ОШИБОК {len(failed)}" if failed else ""))
        if removed:
            msg += "\nСнято: " + ", ".join(removed[:15]) + ("…" if len(removed) > 15 else "")
        msg += f"\nЛежит в {TRASH} ещё {TRASH_KEEP_DAYS} дн. Ветки целы."
        run([TG_SEND, msg], timeout=15)
    return 0


if __name__ == "__main__":
    sys.exit(main())
