"""Автомат ночной доставки Understat против заглушек (#1432).

Настоящий `deploy/understat/auto_deliver.sh` гоняется целиком на «установленной» копии с
ЕДИНСТВЕННОЙ правкой — фиксированный PATH автомата получает впереди каталог заглушек
(`docker`, `date`, `curl`, `pgrep`, `sleep`). Та же копия лежит в тестовом репозитории:
автомат сверяет себя с master по md5.

Git — настоящий: репозиторий создаётся `git init -b master`, коммит 1 — «бой», коммит 2 —
master с правками сценария; боевое дерево — клон на коммите 1, канонический клон — клон с
origin. Заглушка метабазы отвечает по подстрокам SQL, но ответы выводит из содержимого
боевого дерева, как в бою: маркер BROKEN — DAG «не импортируется» (`t|f`), маркер IMPORTERR —
своя строка `import_error` Understat; запрос `import_error` без фильтра Understat получает 6
(чужие строки WhoScored), файл `stale` — планировщик не перечитывает DAG (`f|f`). На каждый
`now()` заглушка снимает содержимое client.py — так видно, что метка взята после записи.
Ни боевое дерево, ни docker, ни сеть тесты не трогают.
"""

from __future__ import annotations

from pathlib import Path
import stat
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[3]
AUTO = ROOT / "deploy" / "understat" / "auto_deliver.sh"
PATH_LINE = "export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin\n"
NIGHT = "2026-09-24 01:10:00"


def epoch(stamp: str) -> int:
    from datetime import datetime, timezone
    return int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp())
DAY = "20260924"
MAIN = "scrapers/understat/client.py"
# Разрешённое отставание (#1594): в стенде alerts.py «до #1477» — этот текст; его blob
# подставляется в ALLOWED_LAG установленной копии (и в копию в тестовом master).
LAG_BODY = "def telegram_on_failure(ctx): pass  # до #1477\n"
LAG_BLOB = subprocess.run(["git", "hash-object", "--stdin"], input=LAG_BODY, capture_output=True,
                          text=True, check=True).stdout.strip()

BASE_FILES = {
    "scrapers/__init__.py": "",
    "scrapers/base/base_scraper.py": "BASE = 1\n",
    "scrapers/utils/__init__.py": "",
    "dags/utils/__init__.py": "",
    "dags/utils/config.py": "SCHEDULES = {}\n",
    "dags/utils/default_args.py": "DEFAULT_ARGS = {}\n",
    "dags/utils/alerts.py": "def telegram_on_failure(ctx): pass\n",
    "dags/utils/medallion_config.py": "FLOOR = 1\n",
    "scrapers/utils/retry_policy.py": "RETRY = 1\n",
    "scrapers/understat/__init__.py": "",
    "scrapers/understat/client.py": "VERSION = 1\n",
    "dags/utils/understat_tasks.py": "TASKS = 1\n",
    "dags/scripts/run_understat_scraper.py": "RUN = 1\n",
    "dags/dag_backfill_understat.py": "BACKFILL = 1\n",
    "dags/dag_ingest_understat.py": "INGEST = 1\n",
}


def _script(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/bash\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
        cwd=str(repo), capture_output=True, text=True, check=True,
    ).stdout.strip()


class Stand:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.stubs, self.ss = tmp / "bin", tmp / "stub-state"
        self.state, self.out = tmp / "state", tmp / "out"
        for d in (self.stubs, self.ss):
            d.mkdir()
        text = AUTO.read_text(encoding="utf-8")
        assert text.count(PATH_LINE) == 1, "автомат перестал фиксировать PATH — правь тест"
        self.installed_text = text.replace(PATH_LINE, PATH_LINE.replace("export PATH=", f"export PATH={self.stubs}:"))
        lag = [ln for ln in text.splitlines() if ln.startswith('ALLOWED_LAG="')]
        assert len(lag) == 1, lag
        self.installed_text = self.installed_text.replace(lag[0], f'ALLOWED_LAG="dags/utils/alerts.py={LAG_BLOB}"')
        self.installed = tmp / "understat-auto-deliver.sh"
        self.installed.write_text(self.installed_text, encoding="utf-8")
        self.installed.chmod(0o755)
        self.source = tmp / "source"
        self.source.mkdir()
        _git(self.source, "init", "-q", "-b", "master")
        for rel, body in BASE_FILES.items():
            self.write(rel, body)
        self.write("deploy/understat/auto_deliver.sh", self.installed_text)
        self.write("deploy/shared/safe_auto_deliver_guard.py",
                   (ROOT / "deploy/shared/safe_auto_deliver_guard.py").read_text())
        self.write("deploy/understat/safe_auto_deliver_guard.py",
                   (AUTO.parent / "safe_auto_deliver_guard.py").read_text())
        _git(self.source, "add", "-A")
        _git(self.source, "commit", "-q", "-m", "бой")
        self.base = _git(self.source, "rev-parse", "HEAD")
        self.tree = tmp / "tree"
        subprocess.run(["git", "clone", "-q", str(self.source), str(self.tree)], check=True)
        _git(self.tree, "checkout", "-q", "--detach", self.base)
        self.repo = tmp / "canon"
        subprocess.run(["git", "clone", "-q", str(self.source), str(self.repo)], check=True)
        self.state.mkdir()
        (self.state / "understat-accepted").write_text(self.base + "\n", encoding="utf-8")
        self.tg_env = tmp / "telegram.env"
        self.tg_env.write_text("TELEGRAM_BOT_TOKEN=fake\nTELEGRAM_CHAT_ID=1\n", encoding="utf-8")
        (self.ss / "now").write_text(NIGHT, encoding="utf-8")
        self._stubs()

    def write(self, rel: str, body: str) -> None:
        path = self.source / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")

    def master(self, changes: dict[str, str | None], renames: dict[str, str] | None = None) -> str:
        for rel, body in changes.items():
            if body is None:
                _git(self.source, "rm", "-q", rel)
            else:
                self.write(rel, body)
        for old, new in (renames or {}).items():
            (self.source / new).parent.mkdir(parents=True, exist_ok=True)
            _git(self.source, "mv", old, new)
        _git(self.source, "add", "-A")
        _git(self.source, "commit", "-q", "-m", "master")
        return _git(self.source, "rev-parse", "HEAD")

    def _stubs(self) -> None:
        ss, tree = self.ss, self.tree
        _script(self.stubs / "docker", f'''sql="${{@: -1}}"
echo "$sql" >> {ss}/docker.log
case "$sql" in
  *has_import_errors*)
    echo "$sql" | grep -o "dag_id='[a-z_]*'" >> {ss}/dags_queried
    if [ -f {ss}/stale ]; then echo "f|f"
    elif grep -rqs BROKEN {tree}/scrapers/understat {tree}/dags; then echo "t|f"; else echo "f|t"; fi ;;
  *import_error*"like '%understat%'"*) grep -rqs IMPORTERR {tree}/scrapers/understat {tree}/dags && echo 1 || echo 0 ;;
  *import_error*) echo 6 ;;
  *next_dagrun*) cat {ss}/next_run 2>/dev/null || echo 0 ;;
  *task_instance*) cat {ss}/busy 2>/dev/null || echo 0 ;;
  *"now()"*) cat {tree}/scrapers/understat/client.py >> {ss}/now_snapshots; echo "2026-09-24 01:10:05+00" ;;
  *) echo "неизвестный SQL: $sql" >&2; exit 1 ;;
esac
''')
        _script(self.stubs / "date", f'''args=(); for a in "$@"; do [ "$a" = -u ] || args+=("$a"); done
exec /bin/date -u -d "$(cat {ss}/now)" "${{args[@]}}"
''')
        _script(self.stubs / "curl", f'printf "%s\\n" "$*" >> {ss}/tg.log; echo \'{{"ok":true}}\'\n')
        _script(self.stubs / "pgrep", "exit 1\n")
        _script(self.stubs / "sleep", "exit 0\n")

    def run(self, *args: str) -> subprocess.CompletedProcess:
        env = {
            "HOME": str(self.tmp), "TREE": str(self.tree), "REPO": str(self.repo),
            "STATE": str(self.state), "OUT": str(self.out), "TG_ENV": str(self.tg_env),
        }
        return subprocess.run(
            ["bash", str(self.installed), *args], env=env, capture_output=True, text=True, timeout=120,
        )

    def accepted(self) -> str:
        return (self.state / "understat-accepted").read_text(encoding="utf-8").strip()

    def tg(self) -> str:
        path = self.ss / "tg.log"
        return path.read_text(encoding="utf-8") if path.exists() else ""

    def log(self) -> str:
        path = self.out / "auto_deliver.log"
        return path.read_text(encoding="utf-8") if path.exists() else ""

    def tree_text(self, rel: str) -> str:
        return (self.tree / rel).read_text(encoding="utf-8")


@pytest.fixture
def stand(tmp_path: Path) -> Stand:
    return Stand(tmp_path)


def test_nothing_to_deliver_moves_base_without_writes(stand: Stand) -> None:
    sha = stand.master({"README.md": "не Understat\n"})
    res = stand.run()
    assert res.returncode == 0, res.stdout + res.stderr
    assert stand.accepted() == sha
    assert "нечего доставлять" in stand.log()
    assert not (stand.out / DAY).exists()
    assert stand.tg() == ""
    assert not list(stand.state.glob("understat-auto-deliver-attempted-*"))


@pytest.mark.parametrize("shared", ["dags/utils/config.py", "dags/utils/alerts.py", "scrapers/base/base_scraper.py"])
def test_shared_module_drift_cancels(stand: Stand, shared: str) -> None:
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    (stand.tree / shared).write_text("# живая правка общего модуля\n", encoding="utf-8")
    res = stand.run("--check")
    assert res.returncode == 1
    assert f"ОТМЕНА: общий модуль {shared} в бою ≠ master" in res.stdout
    assert stand.tg() == ""
    res = stand.run()
    assert res.returncode == 1
    assert f"ОТМЕНА: общий модуль {shared} в бою ≠ master" in stand.log()
    assert f"общий модуль {shared}" in stand.tg()
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert stand.accepted() == stand.base


@pytest.mark.parametrize("kind", ["extra_in_tree", "deleted_in_master"])
def test_shared_module_composition_drift_cancels(stand: Stand, kind: str) -> None:
    if kind == "extra_in_tree":
        stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
        (stand.tree / "scrapers/utils/stray.py").write_text("X = 1\n", encoding="utf-8")
        name = "scrapers/utils/stray.py"
    else:
        stand.master({"scrapers/understat/client.py": "VERSION = 2\n", "scrapers/utils/retry_policy.py": None})
        name = "scrapers/utils/retry_policy.py"
    (stand.tree / "scrapers/utils/__pycache__").mkdir()
    (stand.tree / "scrapers/utils/__pycache__/x.cpython-311.pyc").write_bytes(b"\0")
    res = stand.run("--check")
    assert res.returncode == 1
    assert f"ОТМЕНА: общий модуль {name} в бою ≠ master" in res.stdout
    res = stand.run()
    assert res.returncode == 1
    assert f"общий модуль {name}" in stand.tg()
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"


def test_delivers_in_place_creates_new_module_and_rolls_back_by_hand(stand: Stand) -> None:
    sha = stand.master({
        "scrapers/understat/client.py": "VERSION = 2\n",
        "scrapers/understat/extra.py": "EXTRA = 1\n",
        "dags/dag_ingest_understat.py": "INGEST = 2\n",
    })
    inode = (stand.tree / "scrapers/understat/client.py").stat().st_ino
    res = stand.run()
    assert res.returncode == 0, res.stdout + res.stderr
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 2\n"
    assert (stand.tree / "scrapers/understat/client.py").stat().st_ino == inode
    assert stand.tree_text("scrapers/understat/extra.py") == "EXTRA = 1\n"
    assert stand.tree_text("dags/dag_ingest_understat.py") == "INGEST = 2\n"
    bk = stand.out / DAY
    assert (bk / f"scrapers/understat/client.py.prev-{DAY}").read_text(encoding="utf-8") == "VERSION = 1\n"
    assert (bk / f"scrapers/understat/extra.py.absent-{DAY}").exists()
    # Порядок записи: модули Understat раньше DAG.
    assert (bk / "files").read_text(encoding="utf-8").split("\n")[:3] == [
        "M scrapers/understat/client.py", "A scrapers/understat/extra.py", "M dags/dag_ingest_understat.py"]
    assert stand.accepted() == sha
    assert not (stand.state / "understat-inflight").exists()
    assert "доставлено" in (stand.out / "journal.log").read_text(encoding="utf-8")
    assert f"доставлено 3 файлов из {sha[:7]}" in stand.tg()
    # Метка приёмки взята после записи; приёмка смотрит оба DAG с запасом на идущий разбор.
    assert (stand.ss / "now_snapshots").read_text(encoding="utf-8").splitlines()[0] == "VERSION = 2"
    assert set((stand.ss / "dags_queried").read_text(encoding="utf-8").split()) == {
        "dag_id='dag_ingest_understat'", "dag_id='dag_backfill_understat'"}
    assert "interval '60 seconds'" in (stand.ss / "docker.log").read_text(encoding="utf-8")

    (stand.ss / "next_run").write_text(str(epoch(NIGHT) + 600), encoding="utf-8")   # прогон через 10 мин
    res = stand.run("--rollback", DAY)
    assert res.returncode == 1 and "до запуска сбора по расписанию" in res.stdout
    (stand.ss / "next_run").unlink()
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 2\n"

    (stand.ss / "now").write_text(NIGHT, encoding="utf-8")
    res = stand.run("--rollback", DAY)
    assert res.returncode == 0, res.stdout + res.stderr
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert stand.tree_text("dags/dag_ingest_understat.py") == "INGEST = 1\n"
    assert not (stand.tree / "scrapers/understat/extra.py").exists()
    assert stand.accepted() == stand.base


@pytest.mark.parametrize("kind", ["add_in_dags", "delete", "rename"])
def test_structural_change_needs_hands(stand: Stand, kind: str) -> None:
    if kind == "add_in_dags":
        stand.master({"dags/utils/understat_new.py": "X = 1\n", "dags/dag_ingest_understat.py": "INGEST = 2\n"})
    elif kind == "delete":
        stand.master({"scrapers/understat/client.py": None})
    else:
        stand.master({}, renames={"scrapers/understat/client.py": "scrapers/understat/client2.py"})
    res = stand.run()
    assert res.returncode == 1
    assert "нужны руки: сторож каталогов" in stand.log()
    assert "сторож каталогов" in stand.tg()
    assert stand.tree_text("dags/dag_ingest_understat.py") == "INGEST = 1\n"
    assert (stand.tree / "scrapers/understat/client.py").exists()
    assert stand.accepted() == stand.base


@pytest.mark.parametrize("stray", [None, "scrapers/understat/stray.py", "dags/utils/understat_stray.py"])
def test_foreign_live_edit_stops(stand: Stand, stray: str | None) -> None:
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    if stray is None:
        (stand.tree / "scrapers/understat/client.py").write_text("VERSION = 'живая правка'\n", encoding="utf-8")
        expected = "чужая живая правка: scrapers/understat/client.py"
    else:
        (stand.tree / stray).write_text("X = 1\n", encoding="utf-8")
        expected = f"лишние файлы Understat в бою: {stray}"
    (stand.tree / "scrapers/understat/__pycache__").mkdir()
    (stand.tree / "scrapers/understat/__pycache__/client.cpython-311.pyc").write_bytes(b"\0")
    res = stand.run()
    assert res.returncode == 1
    assert expected in stand.log()
    assert stand.tree_text("scrapers/understat/client.py") != "VERSION = 2\n"
    assert stand.accepted() == stand.base


@pytest.mark.parametrize("cause", ["BROKEN", "IMPORTERR"])
def test_failed_acceptance_rolls_back(stand: Stand, cause: str) -> None:
    stand.master({
        "scrapers/understat/client.py": f"VERSION = 2  # {cause}\n",
        "scrapers/understat/extra.py": "EXTRA = 1\n",
    })
    res = stand.run()
    assert res.returncode == 1, res.stdout + res.stderr
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert not (stand.tree / "scrapers/understat/extra.py").exists()
    assert "🔴 Understat: доставка" in stand.tg() and "откачено" in stand.tg()
    assert stand.accepted() == stand.base
    assert not (stand.state / "understat-inflight").exists()
    assert not (stand.state / "understat-auto-deliver.off").exists()
    assert len(list(stand.state.glob("understat-auto-deliver-attempted-*"))) == 1


def test_unconfirmed_rollback_switches_off(stand: Stand) -> None:
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    (stand.ss / "stale").write_text("", encoding="utf-8")
    res = stand.run()
    assert res.returncode == 2, res.stdout + res.stderr
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert "🆘" in stand.tg() and "НУЖНЫ РУКИ" in stand.tg()
    assert (stand.state / "understat-auto-deliver.off").exists()
    assert (stand.state / "understat-inflight").exists()
    assert stand.accepted() == stand.base
    for latch in stand.state.glob("understat-auto-deliver-attempted-*"):
        latch.unlink()
    res = stand.run()
    assert res.returncode == 0 and "выключатель" in res.stdout


def test_unconfirmed_manual_rollback_switches_off(stand: Stand) -> None:
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    assert stand.run().returncode == 0
    (stand.ss / "stale").write_text("", encoding="utf-8")
    res = stand.run("--rollback", DAY)
    assert res.returncode == 2, res.stdout + res.stderr
    assert "🆘 Understat: ручной откат" in stand.tg()
    assert (stand.state / "understat-auto-deliver.off").exists()
    assert (stand.state / "understat-inflight").read_text(encoding="utf-8").strip() == f"rollback {DAY}"


@pytest.mark.parametrize("why", ["next_run", "busy"])
def test_outside_window_or_busy_does_nothing(stand: Stand, why: str) -> None:
    # Гриль 29.10: окна по часам нет — доставка в любой час; держит только занятость и запас до прогона.
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n"})
    if why == "next_run":
        (stand.ss / "now").write_text("2026-09-24 09:30:00", encoding="utf-8")
        (stand.ss / "next_run").write_text(str(epoch("2026-09-24 09:30:00") + 1799), encoding="utf-8")
    else:
        (stand.ss / "busy").write_text("1\n", encoding="utf-8")
    res = stand.run()
    assert res.returncode == 0
    assert ("до запуска сбора по расписанию" if why == "next_run" else "Understat занят") in stand.log()
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert not list(stand.state.glob("understat-auto-deliver-attempted-*"))
    assert stand.tg() == ""


def test_check_writes_nothing(stand: Stand) -> None:
    stand.master({"scrapers/understat/client.py": "VERSION = 2\n", "scrapers/understat/extra.py": "E = 1\n"})
    res = stand.run("--check")
    assert res.returncode == 0, res.stdout + res.stderr
    assert "к доставке (2)" in res.stdout and "проверки пройдены" in res.stdout
    assert stand.tree_text("scrapers/understat/client.py") == "VERSION = 1\n"
    assert not (stand.tree / "scrapers/understat/extra.py").exists()
    assert not (stand.out / DAY).exists()
    assert stand.accepted() == stand.base
    assert not list(stand.state.glob("understat-auto-deliver-attempted-*"))
    assert not (stand.state / "understat-inflight").exists()
    assert stand.tg() == ""


@pytest.mark.parametrize("tree_alerts, ok", [(LAG_BODY, True), ("def telegram_on_failure(ctx): 3\n", False)])
def test_allowed_lag_of_a_shared_module(stand: Stand, tree_alerts: str, ok: bool) -> None:
    # master ушёл вперёд по alerts.py; бой = разрешённая версия → доставка с записью в журнал,
    # бой = третья версия → отмена, как раньше
    (stand.tree / "dags/utils/alerts.py").write_text(tree_alerts, encoding="utf-8")
    sha = stand.master({MAIN: "VERSION = 2\n",
                        "dags/utils/alerts.py": "def telegram_on_failure(ctx): pass  # после #1477\n"})
    res = stand.run()
    if ok:
        assert res.returncode == 0, res.stdout + res.stderr
        assert stand.tree_text(MAIN) == "VERSION = 2\n" and stand.accepted() == sha
        line = f"общий модуль отстаёт (разрешено): dags/utils/alerts.py={LAG_BLOB[:8]}"
        assert line in stand.log() and line in (stand.out / "journal.log").read_text(encoding="utf-8")
        assert stand.tree_text("dags/utils/alerts.py") == LAG_BODY   # общий модуль не тронут
    else:
        assert res.returncode == 1
        assert "ОТМЕНА: общий модуль dags/utils/alerts.py в бою ≠ master" in stand.log()
        assert stand.tree_text(MAIN) == "VERSION = 1\n" and stand.accepted() == stand.base


def test_tree_equal_to_master_logs_no_lag(stand: Stand) -> None:
    stand.master({MAIN: "VERSION = 2\n"})
    assert stand.run().returncode == 0
    assert "отстаёт" not in stand.log() and stand.tree_text(MAIN) == "VERSION = 2\n"


def test_allowed_lag_does_not_cover_other_shared_files(stand: Stand) -> None:
    # blob разрешён только для alerts.py: тот же текст в другом общем модуле — отмена
    stand.master({MAIN: "VERSION = 2\n", "dags/utils/config.py": "SCHEDULES = {1: 1}\n"})
    (stand.tree / "dags/utils/config.py").write_text(LAG_BODY, encoding="utf-8")
    res = stand.run()
    assert res.returncode == 1 and "ОТМЕНА: общий модуль dags/utils/config.py в бою ≠ master" in stand.log()


@pytest.mark.parametrize("snippet,expected_reason", [
    ('PARSER_VERSION = "v99"\n', "version_or_schema_bump:"),
    ('SQL = "DROP TABLE iceberg.bronze.understat_match"\n', "destructive_dml_or_ddl:"),
])
def test_needs_owner_hold_and_approved_target_release(stand: Stand, snippet: str, expected_reason: str) -> None:
    import json
    sha = stand.master({MAIN: snippet})
    chk = stand.run("--check")
    assert chk.returncode == 0, chk.stdout + chk.stderr
    assert "NEEDS_OWNER (--check)" in chk.stdout
    res1 = stand.run()
    assert res1.returncode == 0, res1.stdout + res1.stderr
    res2 = stand.run()
    assert res2.returncode == 0, res2.stdout + res2.stderr
    assert stand.tree_text(MAIN) == "VERSION = 1\n"
    assert stand.accepted() == stand.base
    assert not (stand.state / "understat-auto-deliver.off").exists()
    assert not list(stand.state.glob("understat-auto-deliver-attempted-*"))
    assert stand.tg().count("sendMessage") == 1
    info = json.loads((stand.state / "understat-needs-owner.json").read_text(encoding="utf-8"))
    assert info["verdict"] == "NEEDS_OWNER" and info["target_sha"] == sha
    assert any(r.startswith(expected_reason) for r in info["owner_reasons"])

    (stand.state / "understat-approved-target").write_text(sha + "\n", encoding="utf-8")
    res3 = stand.run()
    assert res3.returncode == 0, res3.stdout + res3.stderr
    assert stand.accepted() == sha
    assert stand.tree_text(MAIN) == snippet
    assert not (stand.state / "understat-needs-owner.json").exists()
    assert not (stand.state / "understat-approved-target").exists()
