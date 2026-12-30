#!/usr/bin/env python3
"""Автодоставка нового контура ESPN (#1507): master → проект espn-live.

Хост-копия /usr/local/libexec/espn/auto_deliver.py, cron */5. Шаг:
  самопроверка (хост-копия = master) → fetch → цель: master, потомок принятого SHA, не
  отклонённый, diff задевает пути контура → Safe Auto-Deliver guard (NEEDS_OWNER держится в
  state/needs_owner.json без включения off, пока нет state/approved_target) → окно (нет
  running/queued dag_espn_current и dag_espn_history, до волны 01:20/07:20/13:20/19:20 UTC ≥ 30 мин) →
  git archive → /opt/espn/releases/release-<sha> (ro) → [airflow-init при смене pools.json] →
  up -d --no-deps --force-recreate scheduler/webserver → приёмка по metadb, байтам в контейнере,
  пулам и env → успех: пин + симлинк current; провал: тот же up на принятом, SHA → rejected.

Единственный пин — state/accepted (живой SHA); корень релиза выводится из него, в env-файле
его нет. Режимы: без аргументов (cron) | --target <sha> | --rollback | --seed <sha>.
Выключатель — файл state/off. README «Доставка» — посев, откат, выключатель.
"""
from __future__ import annotations

import argparse
import ast
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT = "espn-live"
SELF_REL = "deploy/espn/auto_deliver.py"
COMPOSE_REL = "deploy/espn/airflow.compose.yaml"
POOLS_REL = "deploy/espn/pools.json"
DAG_DIR_REL = "deploy/espn/dags"
DAG_ID = "dag_espn_current"
HISTORY_DAG_ID = "dag_espn_history"
# Выкат ждёт идущий прогон любого из них (история — ≤ 35 мин, #1509).
BUSY_DAGS = (DAG_ID, HISTORY_DAG_ID)
METADB = f"{PROJECT}-airflow-metadb-1"
SCHEDULER = f"{PROJECT}-airflow-scheduler-1"
SERVICES = ("airflow-scheduler", "airflow-webserver")
LABEL = "espn.release_root"
DEFAULT_POOL = "default_pool"   # пул Airflow, не наш: в pools.json его нет
# Что попадает в корень релиза (всё, что монтирует compose).
ARCHIVE_PATHS = ("deploy/espn", "scrapers", "configs/espn")
# Пути контура сверх замыкания импортов DAG: код доставки и данные, которые читает код.
STATIC_PATHS = ("deploy/espn", "configs/espn")
# Точки входа вне DAG, которые исполняются из смонтированного кода (offline replay #2108).
ENTRY_MODULES = ("scrapers/espn/reparse_raw.py",)
# Байты в контейнере = корню релиза: путь в корне → путь в контейнере.
BYTE_CHECK = {"deploy/espn/dags": "/opt/airflow/dags", "scrapers/espn": "/opt/airflow/scrapers/espn"}
DAGS_TARGET = "/opt/airflow/dags"
WAVE_HOURS = (1, 7, 13, 19)
WAVE_MINUTE = 20
WINDOW = timedelta(minutes=30)   # запас до волны ≥ 2× потолка переключения (гриль 29.10; было 10 мин)
ACCEPT_TIMEOUT_S = 420
ACCEPT_POLL_S = 20
KEEP_ROOTS = 3
RELEASE_PREFIX = "release-"
LEGACY_RELEASE_PREFIX = "espn-release-"
CURRENT_LINK = "current"
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_GUARD_MOD = None


def _default_env_file() -> Path:
    preferred = Path("/etc/data-platform/espn.env")
    return preferred if preferred.is_file() else Path("/root/.secrets/espn.env")


def _load_guard_module():
    global _GUARD_MOD
    if _GUARD_MOD is not None:
        return _GUARD_MOD
    guard_path = Path(__file__).resolve().with_name("safe_auto_deliver_guard.py")
    spec = importlib.util.spec_from_file_location("espn_safe_auto_deliver_guard", guard_path)
    if spec is None or spec.loader is None:
        raise Stop(f"не загружен классификатор {guard_path}", "guard")
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("espn_safe_auto_deliver_guard", mod)
    spec.loader.exec_module(mod)
    _GUARD_MOD = mod
    return mod


def _classify_espn_diff(changed_paths: list[str], diff_text: str, *, prod_sha: str, target_sha: str):
    return _load_guard_module().classify_diff(
        changed_paths,
        diff_text,
        prod_sha=prod_sha,
        target_sha=target_sha,
    )


@dataclass
class Paths:
    repo: Path = Path("/root/data-platform-football")
    deploy_dir: Path = Path("/var/lib/dpf/espn")
    release_parent: Path = Path("/opt/espn/releases")
    env_file: Path = field(default_factory=_default_env_file)
    tg_env: Path = Path("/root/.claude/telegram.env")
    self_file: Path = field(default_factory=lambda: Path(__file__).resolve())

    @property
    def state(self) -> Path:
        return self.deploy_dir / "state"

    def root(self, sha: str) -> Path:
        return self.release_parent / f"{RELEASE_PREFIX}{sha}"

    @property
    def current(self) -> Path:
        return self.release_parent / CURRENT_LINK


class Stop(Exception):
    """Доставку не начинаем (или уже откатили): причина уходит в лог и Telegram."""


class Host:
    """Все побочные эффекты: процессы, часы, Telegram. Тесты подменяют."""

    def __init__(self, paths: Paths):
        self.paths = paths

    def run(self, cmd, *, env=None, timeout=900):
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=timeout)
        except subprocess.TimeoutExpired:
            return 124, "", f"timeout {timeout}s"
        return p.returncode, p.stdout, p.stderr

    def now(self) -> datetime:
        return datetime.now(timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def log(self, msg: str) -> None:
        print(f"{self.now():%Y-%m-%dT%H:%M:%SZ} {msg}", flush=True)

    def telegram(self, text: str) -> bool:
        try:
            env = read_env_file(self.paths.tg_env)
            data = urllib.parse.urlencode({"chat_id": env["TELEGRAM_CHAT_ID"], "text": text}).encode()
            url = f"https://api.telegram.org/bot{env['TELEGRAM_BOT_TOKEN']}/sendMessage"
            with urllib.request.urlopen(url, data=data, timeout=15) as resp:
                return json.load(resp).get("ok") is True
        except Exception as exc:  # алерт не должен ронять доставку
            self.log(f"АЛЕРТ НЕ ДОСТАВЛЕН ({type(exc).__name__}): {text}")
            return False


def read_env_file(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            out[key.strip().removeprefix("export ").strip()] = value.strip().strip("'\"")
    return out


def is_proxy_name(name: str) -> bool:
    return name.upper().endswith("_PROXY")


# ---------- состояние ----------

def read_sha(path: Path) -> str | None:
    try:
        value = path.read_text().strip()
    except FileNotFoundError:
        return None
    return value if SHA_RE.match(value) else None


def write_atomic(path: Path, text: str) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    try:
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def read_rejected(state: Path) -> list[str]:
    try:
        return [s for s in (state / "rejected").read_text().split() if SHA_RE.match(s)]
    except FileNotFoundError:
        return []


def add_rejected(state: Path, sha: str) -> None:
    if sha not in read_rejected(state):
        with open(state / "rejected", "a") as f:
            f.write(sha + "\n")


def notify_once(h: Host, key: str, text: str) -> None:
    """Затяжная остановка (каждые 5 мин одна и та же) — в Telegram раз в сутки."""
    marker = h.paths.state / "notified"
    stamp = f"{h.now():%Y%m%d} {key}"
    try:
        seen = marker.read_text().splitlines()
    except FileNotFoundError:
        seen = []
    if stamp in seen:
        return
    if h.telegram(text):
        write_atomic(marker, "\n".join([*seen[-50:], stamp]) + "\n")


# ---------- git ----------

def git(h: Host, *args: str) -> str:
    rc, out, err = h.run(["git", "-C", str(h.paths.repo), *args], timeout=300)
    if rc != 0:
        raise Stop(f"git {args[0]} не удался: {err.strip()[:200]}")
    return out


def git_ok(h: Host, *args: str) -> bool:
    return h.run(["git", "-C", str(h.paths.repo), *args], timeout=300)[0] == 0


def git_file(h: Host, sha: str, rel: str) -> str | None:
    rc, out, _ = h.run(["git", "-C", str(h.paths.repo), "show", f"{sha}:{rel}"], timeout=60)
    return out if rc == 0 else None


def import_closure(read, entries) -> set[str]:
    """Файлы репозитория, которые транзитивно импортируют entries (в т.ч. относительные и
    ленивые импорты внутри функций). Не идём внутрь модульного `__getattr__` (PEP 562): он
    отдаёт ленивые экспорты по имени (scrapers/espn/__init__.py → старый ESPNScraper), а
    `from scrapers.espn import wave` его экспорт не трогает. read(rel) → текст или None."""
    def module_file(name: str) -> str | None:
        base = name.replace(".", "/")
        for rel in (f"{base}.py", f"{base}/__init__.py"):
            if read(rel) is not None:
                return rel
        return None

    seen: set[str] = set()
    stack = list(entries)
    while stack:
        rel = stack.pop()
        if rel in seen:
            continue
        seen.add(rel)
        package = rel.rsplit("/", 1)[0].replace("/", ".") if "/" in rel else ""
        try:
            tree = ast.parse(read(rel), rel)
        except SyntaxError:
            continue   # сломанный файл (отклонённый релиз) — сам в контуре, импортов не даёт
        lazy = {id(n) for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "__getattr__"}
        nodes = [tree]
        while nodes:
            node = nodes.pop()
            nodes.extend(n for n in ast.iter_child_nodes(node) if id(n) not in lazy)
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    parts = package.split(".")
                    parts = parts[: len(parts) - node.level + 1]
                    mod = ".".join([*parts, node.module] if node.module else parts)
                else:
                    mod = node.module or ""
                names = [mod, *(f"{mod}.{a.name}" for a in node.names)]
            for name in names:
                parts = name.split(".")
                for i in range(1, len(parts) + 1):
                    found = module_file(".".join(parts[:i]))
                    if found and found not in seen:
                        stack.append(found)
    return seen


def contour_paths(h: Host, sha: str) -> set[str]:
    """Пути контура в коммите: STATIC_PATHS + замыкание импортов DAG из deploy/espn/dags
    и ENTRY_MODULES."""
    cache: dict[str, str | None] = {}

    def read(rel):
        if rel not in cache:
            cache[rel] = git_file(h, sha, rel)
        return cache[rel]

    listing = git(h, "ls-tree", "-r", "--name-only", sha, "--", DAG_DIR_REL).split()
    dags = [p for p in listing if p.endswith(".py")]
    entries = [*dags, *(rel for rel in ENTRY_MODULES if read(rel) is not None)]
    return set(STATIC_PATHS) | import_closure(read, entries)


def contour_differs(h: Host, a: str, b: str) -> bool:
    paths = sorted(contour_paths(h, a) | contour_paths(h, b))
    # Документация и host units не исполняются в контейнере и не требуют его рестарта.
    paths += [":(exclude)deploy/espn/README.md", ":(exclude)deploy/espn/systemd/**"]
    return bool(git(h, "diff", "--name-only", a, b, "--", *paths).strip())


# ---------- окно ----------

def next_wave(now: datetime) -> datetime:
    day = now.replace(minute=WAVE_MINUTE, second=0, microsecond=0)
    for days in (0, 1):
        for hour in WAVE_HOURS:
            wave = (day + timedelta(days=days)).replace(hour=hour)
            if wave > now:
                return wave
    raise AssertionError("unreachable")


def psql(h: Host, sql: str) -> str | None:
    rc, out, _ = h.run(["docker", "exec", METADB, "psql", "-U", "airflow", "-d", "airflow",
                        "-At", "-c", sql], timeout=60)
    return out.strip() if rc == 0 else None


def busy_reason(h: Host) -> str | None:
    now = h.now()
    wave = next_wave(now)
    if wave - now < WINDOW:
        return f"до волны {wave:%H:%M} UTC меньше {int(WINDOW.total_seconds() // 60)} мин"
    for dag_id, what in zip(BUSY_DAGS, ("волна", "история")):
        n = psql(h, f"SELECT count(*) FROM dag_run WHERE dag_id = '{dag_id}' "
                    "AND state IN ('running', 'queued')")
        if n is None:
            return f"metadb {METADB} не отвечает"
        if n != "0":
            return f"идёт {what}: {dag_id} running/queued = {n}"
    return None


# ---------- корни релиза ----------

def build_root(h: Host, sha: str) -> Path:
    root = h.paths.root(sha)
    if root.is_dir():
        return root
    tmp = h.paths.release_parent / f".{RELEASE_PREFIX}{sha}.tmp"
    if tmp.exists():
        make_writable(tmp)
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    try:
        rc, _, err = h.run(["bash", "-c", 'set -o pipefail; git -C "$1" archive "$2" -- "${@:4}" | tar -x -C "$3"',
                            "archive", str(h.paths.repo), sha, str(tmp), *ARCHIVE_PATHS], timeout=300)
        if rc != 0:
            raise Stop(f"git archive {sha[:12]} не удался: {err.strip()[:200]}")
        for path in sorted(tmp.rglob("*"), key=lambda item: len(item.parts), reverse=True):
            if not path.is_symlink():
                path.chmod(path.stat().st_mode & ~0o222)
        tmp.chmod(tmp.stat().st_mode & ~0o222)
        os.replace(tmp, root)
    except BaseException:
        if tmp.exists():
            try:
                make_writable(tmp)
            except OSError:
                pass
            shutil.rmtree(tmp, ignore_errors=True)
        raise
    return root


def make_writable(root: Path) -> None:
    for path in [root, *root.rglob("*")]:
        if not path.is_symlink():
            path.chmod(path.stat().st_mode | 0o200)


def update_current_symlink(paths: Paths, root: Path) -> None:
    """Атомарно переключить симлинк release_parent/current на каталог релиза."""
    paths.release_parent.mkdir(parents=True, exist_ok=True)
    current = paths.current
    tmp = paths.release_parent / f".{CURRENT_LINK}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
    target = root.name if root.parent == paths.release_parent else str(root)
    try:
        os.symlink(target, tmp)
        os.replace(tmp, current)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def cleanup_roots(h: Host) -> None:
    """Храним KEEP_ROOTS последних корней и корни accepted/accepted-prev; старший удаляем,
    только если на него не ссылается метка ни одного контейнера (в т.ч. остановленного)."""
    state = h.paths.state
    keep = {read_sha(state / "accepted"), read_sha(state / "accepted-prev")}
    roots = sorted((p for p in h.paths.release_parent.glob(f"{RELEASE_PREFIX}*")
                    if p.is_dir() and not p.is_symlink() and SHA_RE.match(p.name[len(RELEASE_PREFIX):])),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    for root in roots[KEEP_ROOTS:]:
        if root.name[len(RELEASE_PREFIX):] in keep:
            continue
        rc, out, _ = h.run(["docker", "ps", "-a", "-q", "--filter", f"label={LABEL}={root}"], timeout=60)
        if rc != 0 or out.strip():
            h.log(f"корень {root} не удалён: {'на него ссылается контейнер' if rc == 0 else 'docker ps упал'}")
            continue
        make_writable(root)
        shutil.rmtree(root)
        h.log(f"удалён старый корень {root}")


# ---------- выкат и приёмка ----------

def compose(h: Host, root: Path, *args: str) -> tuple[int, str]:
    cmd = ["docker", "compose", "-p", PROJECT, "--project-directory", str(h.paths.deploy_dir),
           "-f", str(root / COMPOSE_REL), "--env-file", str(h.paths.env_file), *args]
    env = {k: v for k, v in os.environ.items() if not is_proxy_name(k)}
    env["ESPN_RELEASE_ROOT"] = str(root)
    rc, out, err = h.run(cmd, env=env, timeout=900)
    return rc, (err or out).strip()[-300:]


def check_env_file(h: Host) -> None:
    path = h.paths.env_file
    if not path.is_file():
        raise Stop(f"нет env-файла {path}")
    if path.stat().st_mode & 0o077:
        raise Stop(f"{path}: права шире 0600")
    names = read_env_file(path)
    bad = sorted(n for n in names if n == "ESPN_RELEASE_ROOT" or is_proxy_name(n))
    if bad:
        raise Stop(f"{path} задаёт {', '.join(bad)} — корень релиза пинует только state/accepted, прокси запрещены")


def pools_of(root: Path) -> dict[str, str]:
    """Пулы кода: имя → 'слоты|include_deferred' (как их отдаёт metadb)."""
    return {name: f"{int(cfg['slots'])}|{'t' if cfg.get('include_deferred', False) else 'f'}"
            for name, cfg in json.loads((root / POOLS_REL).read_text()).items()}


def roll_out(h: Host, root: Path, init: bool) -> str | None:
    """Выкат корня; None — успех, иначе причина."""
    if init:
        rc, err = compose(h, root, "run", "--rm", "--no-deps", "-T", "airflow-init")
        if rc != 0:
            return f"airflow-init rc={rc}: {err}"
    rc, err = compose(h, root, "up", "-d", "--no-deps", "--force-recreate", *SERVICES)
    if rc != 0:
        return f"compose up rc={rc}: {err}"
    return None


def host_hashes(base: Path) -> dict[str, str]:
    return {str(p.relative_to(base)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(base.rglob("*")) if p.is_file() and "__pycache__" not in p.parts}


def container_hashes(h: Host, target: str) -> dict[str, str] | None:
    rc, out, _ = h.run(["docker", "exec", SCHEDULER, "sh", "-c",
                        'cd "$1" && find . -type f ! -path "*/__pycache__/*" -exec sha256sum {} +',
                        "sh", target], timeout=120)
    if rc != 0:
        return None
    hashes = {}
    for line in out.splitlines():
        digest, _, name = line.partition("  ")
        hashes[name.removeprefix("./")] = digest
    return hashes


def static_checks(h: Host, root: Path) -> str | None:
    rc, out, _ = h.run(["docker", "inspect", "--format", "{{json .Mounts}}|{{json .Config.Env}}",
                        SCHEDULER], timeout=60)
    if rc != 0:
        return f"docker inspect {SCHEDULER} не удался"
    mounts_json, _, env_json = out.strip().partition("|")
    sources = {m.get("Destination"): m.get("Source") for m in json.loads(mounts_json)}
    if sources.get(DAGS_TARGET) != str(root / DAG_DIR_REL):
        return f"{DAGS_TARGET} смонтирован из {sources.get(DAGS_TARGET)}, а не из {root}"
    proxies = sorted({e.split("=", 1)[0] for e in json.loads(env_json)
                      if is_proxy_name(e.split("=", 1)[0])})
    if proxies:
        return f"в env контейнера прокси: {', '.join(proxies)}"
    for rel, target in BYTE_CHECK.items():
        got = container_hashes(h, target)
        if got is None:
            return f"байты {target} в контейнере не прочитаны"
        if got != host_hashes(root / rel):
            return f"байты {target} в контейнере ≠ {rel} корня релиза"
    want = pools_of(root)
    out = psql(h, "SELECT pool || '|' || slots || '|' || CASE WHEN include_deferred THEN 't' ELSE 'f' END "
                  f"FROM slot_pool WHERE pool <> '{DEFAULT_POOL}' ORDER BY 1")
    if out is None:
        return "пулы не прочитаны: metadb не отвечает"
    have = dict(line.split("|", 1) for line in out.splitlines() if "|" in line)
    wrong = sorted(n for n in want.keys() | have.keys() if have.get(n) != want.get(n))
    if wrong:
        return "пулы ≠ pools.json (слоты|include_deferred): " + ", ".join(
            f"{n}={have.get(n, 'нет')} (надо {want.get(n, 'нет')})" for n in wrong)
    return None


def dag_ids(root: Path) -> list[str]:
    """DAG, которые приёмка ждёт перечитанными: всегда dag_espn_current (корень без актуалки
    не принимается) + каждый deploy/espn/dags/dag_*.py корня (файл = dag_id; откат на корень
    без истории не ждёт её разбора)."""
    return sorted({DAG_ID} | {p.stem for p in (root / DAG_DIR_REL).glob("dag_*.py")})


def accept(h: Host, root: Path, cut: str) -> str | None:
    """Приёмка выката (≤ 7 мин): каждый DAG корня перечитан без ошибок; None — принято."""
    deadline = h.now() + timedelta(seconds=ACCEPT_TIMEOUT_S)
    wanted = dag_ids(root)
    reason = f"{', '.join(wanted)} не перечитан(ы) за {ACCEPT_TIMEOUT_S // 60} мин"
    while True:
        fresh = psql(h, f"SELECT filename FROM import_error WHERE \"timestamp\" > timestamptz '{cut}' ORDER BY 1")
        if fresh:
            return f"import_error после выката: {fresh.splitlines()[0][:200]}"
        errors = psql(h, "SELECT count(*) FROM import_error")
        dags = {dag_id: psql(h, f"SELECT has_import_errors, last_parsed_time > timestamptz '{cut}' "
                                f"FROM dag WHERE dag_id = '{dag_id}'") for dag_id in wanted}
        if errors == "0" and all(dag == "f|t" for dag in dags.values()):
            break
        if errors is None or any(dag is None for dag in dags.values()):
            reason = f"metadb {METADB} не отвечает"
        elif errors != "0":
            reason = f"import_error = {errors}"
        else:
            dag_id, dag = next((k, v) for k, v in dags.items() if v != "f|t")
            reason = f"{dag_id}: has_import_errors|перечитан = '{dag or 'нет в metadb'}'"
        if h.now() >= deadline:
            return reason
        h.sleep(ACCEPT_POLL_S)
    return static_checks(h, root)


def deliver(h: Host, root: Path, init: bool) -> str | None:
    """Выкат + приёмка; None — принято."""
    reason = roll_out(h, root, init)
    if reason:
        return reason
    cut = psql(h, "SELECT now()")
    if cut is None:
        return f"metadb {METADB} не отвечает (now())"
    return accept(h, root, cut)


def switch(h: Host, sha: str, accepted: str, *, label: str, on_success) -> int:
    """Выкатить sha поверх принятого accepted; при провале — вернуть accepted."""
    state = h.paths.state
    root = build_root(h, sha)
    live = h.paths.root(accepted)
    if not live.is_dir():
        live = build_root(h, accepted)
    write_atomic(state / "inflight", f"{sha} {label} {h.now():%Y-%m-%dT%H:%M:%SZ}\n")
    h.log(f"{label}: выкат {sha[:12]} (живой {accepted[:12]})")
    reason = deliver(h, root, init=pools_of(root) != pools_of(live))
    if reason is None:
        on_success()
        (state / "inflight").unlink()
        h.log(f"{label}: принято {sha[:12]}")
        h.telegram(f"✅ ESPN выкачен {sha[:12]} ({label})")
        cleanup_roots(h)
        return 0
    h.log(f"{label}: приёмка {sha[:12]} провалена: {reason} — откат на {accepted[:12]}")
    add_rejected(state, sha)
    back = deliver(h, live, init=pools_of(root) != pools_of(live))
    if back is None:
        (state / "inflight").unlink()
        h.telegram(f"❌ ESPN: {sha[:12]} ({label}) не принят — {reason}; откат на {accepted[:12]} принят")
        return 1
    (state / "off").touch()
    h.telegram(f"🆘 ESPN: {sha[:12]} ({label}) не принят — {reason}; откат на {accepted[:12]} "
               f"НЕ подтверждён — {back}. НУЖНЫ РУКИ; автомат выключен ({state / 'off'})")
    return 2


def seed(h: Host, sha: str) -> int:
    """Первый выкат: metadb → airflow-init → scheduler/webserver, та же приёмка."""
    state = h.paths.state
    if read_sha(state / "accepted"):
        raise Stop("посев: state/accepted уже есть — контур посеян")
    root = build_root(h, sha)
    rc, err = compose(h, root, "up", "-d", "--no-deps", "--wait", "airflow-metadb")
    if rc != 0:
        raise Stop(f"посев: metadb не поднялась rc={rc}: {err}")
    reason = deliver(h, root, init=True)
    if reason:
        raise Stop(f"посев {sha[:12]} не принят: {reason}")
    write_atomic(state / "accepted", sha + "\n")
    update_current_symlink(h.paths, root)
    h.log(f"посев: принято {sha[:12]}")
    h.telegram(f"✅ ESPN: контур {PROJECT} посеян, {sha[:12]}")
    return 0


# ---------- режимы ----------

def self_check(h: Host) -> str:
    master = git(h, "rev-parse", "origin/master").strip()
    want = git_file(h, master, SELF_REL)
    if want is None or want.encode() != h.paths.self_file.read_bytes():
        raise Stop(f"копия автомата {h.paths.self_file} ≠ master {master[:12]} — обнови автомат (README «Доставка»)",
                   "self")
    for rel, local in (
        ("deploy/espn/safe_auto_deliver_guard.py", h.paths.self_file.with_name("safe_auto_deliver_guard.py")),
        ("deploy/shared/safe_auto_deliver_guard.py", h.paths.self_file.parents[1] / "shared" / "safe_auto_deliver_guard.py"),
    ):
        want_guard = git_file(h, master, rel)
        if want_guard is not None and (not local.is_file() or want_guard.encode() != local.read_bytes()):
            raise Stop(
                f"копия классификатора {local} ≠ master {master[:12]} ({rel}) — обнови классификатор",
                "self",
            )
    return master


def pick_cron_target(h: Host, master: str, accepted: str) -> str | None:
    if master == accepted:
        return None
    if not git_ok(h, "merge-base", "--is-ancestor", accepted, master):
        raise Stop(f"master {master[:12]} не потомок живого {accepted[:12]} — нужны руки", "ancestry")
    for bad in read_rejected(h.paths.state):
        if bad != master and not git_ok(h, "cat-file", "-e", f"{bad}^{{commit}}"):
            continue   # ветка --target удалена и коммит собран сборщиком мусора
        if master == bad or not contour_differs(h, bad, master):
            h.log(f"master {master[:12]}: контур = отклонённому {bad[:12]} — ждём исправления")
            return None
    if not contour_differs(h, accepted, master):
        h.log(f"master {master[:12]}: пути контура не менялись с {accepted[:12]}")
        return None
    names_out = git(h, "diff", "--no-renames", "--name-only", f"{accepted}..{master}")
    diff_out = git(h, "diff", "--no-renames", "--unified=0", f"{accepted}..{master}")
    decision = _classify_espn_diff(
        [ln for ln in names_out.splitlines() if ln.strip()],
        diff_out,
        prod_sha=accepted,
        target_sha=master,
    )
    needs_owner_file = h.paths.state / "needs_owner.json"
    if decision.verdict == "NEEDS_OWNER":
        if read_sha(h.paths.state / "approved_target") == master:
            h.log(f"master {master[:12]}: NEEDS_OWNER подтверждён state/approved_target — продолжаем выкат")
            return master
        payload = {
            "verdict": decision.verdict,
            "source": decision.source,
            "prod_sha": decision.prod_sha,
            "target_sha": decision.target_sha,
            "source_paths": decision.source_paths,
            "owner_reasons": decision.owner_reasons,
            "updated_at_utc": f"{h.now():%Y-%m-%dT%H:%M:%SZ}",
        }
        write_atomic(needs_owner_file, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
        reasons_txt = "; ".join(decision.owner_reasons[:4])
        h.log(f"master {master[:12]}: пауза NEEDS_OWNER ({reasons_txt}) — ждём решения владельца")
        notify_once(
            h,
            f"needs_owner:{master[:12]}",
            f"⏸️ ESPN автодоставка ждёт владельца (NEEDS_OWNER, {master[:12]}): {reasons_txt}",
        )
        return None
    needs_owner_file.unlink(missing_ok=True)
    return master


def run(h: Host, args) -> int:
    state = h.paths.state
    if args.seed:
        git(h, "fetch", "-q", "origin")
        self_check(h)
        check_env_file(h)
        return seed(h, git(h, "rev-parse", "--verify", f"{args.seed}^{{commit}}").strip())
    if (state / "off").exists():
        h.log(f"выключатель {state / 'off'} — выход")
        return 0
    if (state / "inflight").exists():
        text = (state / "inflight").read_text().strip()
        h.log(f"висит inflight ({text}) — выход")
        notify_once(h, "inflight", f"🆘 ESPN: незавершённая доставка ({text}) — НУЖНЫ РУКИ")
        return 0
    accepted = read_sha(state / "accepted")
    if accepted is None:
        raise Stop("нет state/accepted — контур не посеян (README «Доставка»)", "accepted")
    git(h, "fetch", "-q", "origin")
    master = self_check(h)
    if args.rollback:
        prev = read_sha(state / "accepted-prev")
        if prev is None:
            raise Stop("--rollback: нет state/accepted-prev")
        target, label = prev, "откат --rollback"
    elif args.target:
        target = git(h, "rev-parse", "--verify", f"{args.target}^{{commit}}").strip()
        label = "--target"
        if target in read_rejected(state):
            raise Stop(f"--target {target[:12]} в rejected")
        if not git_ok(h, "merge-base", "--is-ancestor", accepted, target):
            raise Stop(f"--target {target[:12]} не потомок живого {accepted[:12]}")
        if target == accepted:
            h.log("--target = живой SHA — нечего делать")
            return 0
    else:
        target, label = pick_cron_target(h, master, accepted), "master"
        if target is None:
            return 0
    busy = busy_reason(h)
    if busy:
        h.log(f"{label} {target[:12]}: не в окне — {busy}")
        if args.target or args.rollback:
            raise Stop(f"{label} {target[:12]} не выполнен: {busy}")
        return 0
    check_env_file(h)

    def promote():
        if args.rollback:
            write_atomic(state / "accepted", target + "\n")
            add_rejected(state, accepted)
            (state / "accepted-prev").unlink()
        else:
            write_atomic(state / "accepted-prev", accepted + "\n")
            write_atomic(state / "accepted", target + "\n")
        update_current_symlink(h.paths, h.paths.root(target))
        (state / "needs_owner.json").unlink(missing_ok=True)
        if read_sha(state / "approved_target") == target:
            (state / "approved_target").unlink(missing_ok=True)

    return switch(h, target, accepted, label=label, on_success=promote)


def main(argv=None, host: Host | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--target", help="выкатить этот SHA (потомок живого) вне фильтра путей")
    mode.add_argument("--rollback", action="store_true", help="вернуть state/accepted-prev")
    mode.add_argument("--seed", metavar="SHA", help="первый выкат контура (state/accepted пуст)")
    args = parser.parse_args(argv)
    h = host or Host(Paths())
    h.paths.state.mkdir(parents=True, exist_ok=True)
    with open(h.paths.state / "lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            h.log("другой запуск держит lock — выход")
            return 0
        try:
            return run(h, args)
        except Stop as stop:
            reason = stop.args[0]
            h.log(f"СТОП: {reason}")
            # cron повторяет ту же остановку каждые 5 мин — в Telegram раз в сутки на причину.
            notify_once(h, stop.args[1] if len(stop.args) > 1 else reason,
                        f"⛔ ESPN автодоставка: {reason}")
            return 1


if __name__ == "__main__":
    sys.exit(main())
