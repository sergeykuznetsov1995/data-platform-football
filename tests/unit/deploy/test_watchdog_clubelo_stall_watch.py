"""Behavioral unit tests for deploy/watchdog/clubelo_stall_watch.py."""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
TARGET = Path(
    os.environ.get("CLUBELO_STALL_TARGET")
    or str(ROOT / "deploy" / "watchdog" / "clubelo_stall_watch.py")
)
T0 = datetime(2026, 10, 5, 9, 40, tzinfo=timezone.utc)


def obs(date="2026-10-03", last=T0 - timedelta(minutes=10), first_seen=T0 - timedelta(hours=2), clubs=1741):
    return ("ok", {"date": date, "last": last, "first_seen": first_seen, "clubs": clubs})


@pytest.fixture
def w(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("clubelo_stall_watch", TARGET)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.STATE = tmp_path / "state.json"
    module.sent = []
    module.world = {"paused": False, "fetch": obs(), "tg_ok": True}
    monkeypatch.setattr(module, "dag_paused", lambda: module.world["paused"])
    module.real_latest_fetch = module.latest_fetch
    monkeypatch.setattr(module, "latest_fetch", lambda: module.world["fetch"])
    module.real_snapshot_counts = module.snapshot_counts

    def counts(now):
        if "counts" in module.world:
            return module.world["counts"]
        kind, o = module.world["fetch"]
        return [(o["date"], o["clubs"])] if kind == "ok" else []

    monkeypatch.setattr(module, "snapshot_counts", counts)

    def tg(text):
        if module.world["tg_ok"]:
            module.sent.append(text)
        return module.world["tg_ok"]

    monkeypatch.setattr(module, "tg_send", tg)
    return module


def tick(w, now, *extra):
    argv = ["clubelo_stall_watch.py", "--state", str(w.STATE), "--now", now.isoformat(), *extra]
    old = sys.argv
    sys.argv = argv
    try:
        assert w.main() == 0
    finally:
        sys.argv = old


def fresh(now, **kw):
    return obs(last=now - timedelta(minutes=10), **kw)


STALE = obs(last=T0 - timedelta(hours=13))


def test_site_silent_48h_with_fresh_fetches_is_silent(w):
    for h in range(0, 49):
        now = T0 + timedelta(hours=h)
        w.world["fetch"] = fresh(now, first_seen=T0 - timedelta(hours=2))
        tick(w, now)
    assert w.sent == []


def test_no_fetch_13h_alerts_once_then_reminds(w):
    w.world["fetch"] = obs(last=T0 - timedelta(hours=11))
    tick(w, T0)
    assert w.sent == []
    w.world["fetch"] = STALE
    tick(w, T0)
    assert len(w.sent) == 1 and w.sent[0].startswith("🔴 ClubElo: 13 ч нет успешной выборки /Ranking")
    assert "сбор стоит у нас" in w.sent[0]
    for h in range(1, 24):
        tick(w, T0 + timedelta(hours=h))
    assert len(w.sent) == 1
    tick(w, T0 + timedelta(hours=24))
    assert len(w.sent) == 2 and w.sent[1].startswith("⏳ ClubElo: продолжается")


def test_date_visible_13h_without_snapshot_alerts(w):
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=11), clubs=0)
    tick(w, T0)
    assert w.sent == []
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=0)
    tick(w, T0)
    assert len(w.sent) == 1 and "дата 03.10 видна на сайте 13 ч" in w.sent[0]
    assert "клубов 0 из порога 1654" in w.sent[0]
    assert json.loads(w.STATE.read_text())["episode"]["key"] == "nosnap:2026-10-03"


def test_partial_snapshot_counts_as_missing(w):
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=1653)
    tick(w, T0)
    assert len(w.sent) == 1 and "клубов 1653 из порога 1654" in w.sent[0]
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=1654)
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 2 and w.sent[1].startswith("✅ ClubElo: отбой «нет снимка 03.10» — снимок даты 03.10 есть")


def test_clear_when_fetches_resume(w):
    w.world["fetch"] = STALE
    tick(w, T0)
    w.world["fetch"] = fresh(T0 + timedelta(hours=1))
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 2 and w.sent[1].startswith("✅ ClubElo: отбой «нет выборок /Ranking» — выборки /Ranking идут")
    assert json.loads(w.STATE.read_text())["episode"] is None


def test_new_date_while_old_snapshot_missing_clears_then_new_episode(w):
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=0)
    tick(w, T0)
    w.world["fetch"] = obs(date="2026-10-04", first_seen=T0, clubs=0)
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 2 and "на сайте уже дата 04.10" in w.sent[1]
    w.world["fetch"] = obs(date="2026-10-04", first_seen=T0, clubs=0,
                           last=T0 + timedelta(hours=12, minutes=50))
    tick(w, T0 + timedelta(hours=13))
    assert len(w.sent) == 3 and "дата 04.10 видна на сайте 13 ч" in w.sent[2]


def test_paused_is_silent(w):
    w.world["fetch"] = STALE
    w.world["paused"] = True
    tick(w, T0)
    assert w.sent == []


@pytest.mark.parametrize("kind", ["no_table", "error"])
def test_no_tables_or_trino_down_is_silent(w, kind):
    w.world["fetch"] = (kind, None)
    tick(w, T0)
    assert w.sent == []


def test_metadb_down_keeps_episode(w):
    w.world["fetch"] = STALE
    tick(w, T0)
    w.world["paused"] = None
    tick(w, T0 + timedelta(hours=30))
    assert len(w.sent) == 1
    assert json.loads(w.STATE.read_text())["episode"]["key"] == "nofetch"


def test_pending_when_send_fails(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    state = json.loads(w.STATE.read_text())
    assert len(state["pending"]) == 1 and state["episode"]["key"] == "nofetch"
    w.world["tg_ok"] = True
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 1 and "повтор: первая попытка 09:40 UTC" in w.sent[0]
    assert json.loads(w.STATE.read_text())["pending"] == []


def test_dry_run_sends_nothing_and_writes_no_state(w, capsys):
    w.world["fetch"] = STALE
    tick(w, T0, "--dry-run")
    assert w.sent == [] and not w.STATE.exists()
    assert "DRY: 🔴 ClubElo" in capsys.readouterr().out


def test_tables_without_fetches_alert_after_12h(w):
    w.world["fetch"] = ("no_rows", None)
    tick(w, T0)
    tick(w, T0 + timedelta(hours=12))
    assert w.sent == []
    tick(w, T0 + timedelta(hours=13))
    assert len(w.sent) == 1 and "ни одной успешной выборки /Ranking нет 13 ч" in w.sent[0]
    tick(w, T0 + timedelta(hours=14))
    assert len(w.sent) == 1
    w.world["fetch"] = fresh(T0 + timedelta(hours=15))
    tick(w, T0 + timedelta(hours=15))
    assert len(w.sent) == 2 and w.sent[1].startswith("✅ ClubElo: отбой «нет выборок /Ranking»")


def test_pause_drops_pending(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    assert len(json.loads(w.STATE.read_text())["pending"]) == 1
    w.world["tg_ok"] = True
    w.world["paused"] = True
    tick(w, T0 + timedelta(hours=1))
    assert w.sent == [] and json.loads(w.STATE.read_text())["pending"] == []


def test_table_emptied_mid_episode_is_not_a_clear(w):
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=0)
    tick(w, T0)
    assert len(w.sent) == 1
    w.world["fetch"] = ("no_rows", None)
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 1
    assert json.loads(w.STATE.read_text())["episode"]["key"] == "nosnap:2026-10-03"
    tick(w, T0 + timedelta(hours=24))
    assert len(w.sent) == 2 and w.sent[1].startswith("⏳ ClubElo: продолжается")


def test_pause_resume_gives_fresh_alert(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    w.world["tg_ok"] = True
    w.world["paused"] = True
    tick(w, T0 + timedelta(hours=1))
    w.world["paused"] = False
    tick(w, T0 + timedelta(hours=2))
    assert len(w.sent) == 1 and w.sent[0].startswith("🔴 ClubElo")


def test_undelivered_red_then_recovery_sends_nothing(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    w.world["tg_ok"] = True
    w.world["fetch"] = fresh(T0 + timedelta(hours=1))
    tick(w, T0 + timedelta(hours=1))
    assert w.sent == []
    state = json.loads(w.STATE.read_text())
    assert state["pending"] == [] and state["episode"] is None


def test_reminder_counts_from_delivery(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    for h in range(1, 23):
        tick(w, T0 + timedelta(hours=h))
    w.world["tg_ok"] = True
    tick(w, T0 + timedelta(hours=23))
    assert len(w.sent) == 1 and w.sent[0].startswith("🔴")
    tick(w, T0 + timedelta(hours=25))
    assert len(w.sent) == 1
    tick(w, T0 + timedelta(hours=47))
    assert len(w.sent) == 2 and w.sent[1].startswith("⏳")


def test_red_never_delivered_means_no_clear(w):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    for h in range(0, 24 * 12, 1):
        tick(w, T0 + timedelta(hours=h))
    pending = json.loads(w.STATE.read_text())["pending"]
    assert any(p["text"].startswith("🔴") for p in pending) and len(pending) <= w.PENDING_MAX
    w.world["tg_ok"] = True
    w.world["fetch"] = fresh(T0 + timedelta(hours=24 * 12 + 1))
    tick(w, T0 + timedelta(hours=24 * 12 + 1))
    assert w.sent == []


@pytest.mark.parametrize("world", [{"paused": None}, {"fetch": ("error", None)},
                                   {"fetch": ("no_table", None)}])
def test_unknown_state_does_not_flush_pending(w, world):
    w.world["fetch"] = STALE
    w.world["tg_ok"] = False
    tick(w, T0)
    w.world["tg_ok"] = True
    w.world.update(world)
    tick(w, T0 + timedelta(hours=1))
    assert w.sent == [] and len(json.loads(w.STATE.read_text())["pending"]) == 1


def test_latest_fetch_parses_trino_and_detects_missing_tables(w, monkeypatch):
    answers = {}
    monkeypatch.setattr(w, "trino", lambda sql: answers["show" if sql.startswith("SHOW") else "q"])
    answers["q"] = [["2026-10-03", "2026-10-05 09:30:12.345678", "2026-10-04 13:30:00.000000", "1741"],
                    ["__sentinel__", "", "", ""]]
    kind, o = w.real_latest_fetch()
    assert kind == "ok" and o["date"] == "2026-10-03" and o["clubs"] == 1741
    assert o["last"] == datetime(2026, 10, 5, 9, 30, 12, 345678, tzinfo=timezone.utc)
    answers["q"] = [["__sentinel__", "", "", ""]]
    assert w.real_latest_fetch() == ("no_rows", None)
    answers["q"], answers["show"] = None, [["clubelo_rank_snapshot"]]
    assert w.real_latest_fetch() == ("no_table", None)
    answers["show"] = [["clubelo_rank_snapshot"], ["clubelo_raw_page"]]
    assert w.real_latest_fetch() == ("error", None)


def test_fetch_sql_is_our_side_only(w):
    sql = w.FETCH_SQL
    assert "page = '/Ranking' AND http_status = 200 AND rating_date IS NOT NULL" in sql
    assert "ORDER BY fetched_at DESC LIMIT 1" in sql and "count_if(NOT s.is_provisional)" in sql
    assert w.FETCH_H == 12 and w.SNAPSHOT_H == 12 and w.MIN_CLUBS == 1654


def test_first_full_is_recorded_once_and_kept(w):
    w.world["fetch"] = obs(clubs=1000)
    tick(w, T0)
    assert json.loads(w.STATE.read_text())["first_full"] == {}
    w.world["fetch"] = obs(clubs=1741)
    tick(w, T0 + timedelta(hours=1))
    tick(w, T0 + timedelta(hours=2))
    assert json.loads(w.STATE.read_text())["first_full"] == {"2026-10-03": "2026-10-05T10:40:00Z"}
    w.world["fetch"] = obs(clubs=1000)
    tick(w, T0 + timedelta(hours=3))
    assert json.loads(w.STATE.read_text())["first_full"] == {"2026-10-03": "2026-10-05T10:40:00Z"}


def test_full_rule_uses_the_previous_date(w):
    w.world["counts"] = [("2026-10-01", 1800), ("2026-10-02", 1700), ("2026-10-03", 1700)]
    tick(w, T0)
    assert set(json.loads(w.STATE.read_text())["first_full"]) == {"2026-10-01", "2026-10-03"}
    assert w.is_full(1654, None) and not w.is_full(1653, None) and not w.is_full(1700, 1800)
    assert w.full_dates([("2026-10-02", 1710), ("2026-10-01", 1800)]) == {"2026-10-01", "2026-10-02"}


def test_snapshot_seen_by_rule_not_by_count_clears_nosnap(w):
    w.world["fetch"] = obs(first_seen=T0 - timedelta(hours=13), clubs=1700)
    w.world["counts"] = [("2026-10-02", 1800), ("2026-10-03", 1700)]
    tick(w, T0)
    assert len(w.sent) == 1 and "дата 03.10 видна на сайте 13 ч" in w.sent[0]
    w.world["counts"] = [("2026-10-02", 1800), ("2026-10-03", 1720)]
    tick(w, T0 + timedelta(hours=1))
    assert len(w.sent) == 2 and "снимок даты 03.10 есть" in w.sent[1]


def test_counts_query_failure_is_silent_and_records_nothing(w):
    w.world["fetch"] = STALE
    w.world["counts"] = None
    tick(w, T0)
    state = json.loads(w.STATE.read_text())
    assert w.sent == [] and state["first_full"] == {} and state["episode"] is None


def test_load_first_full_reads_the_state(w, tmp_path):
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"first_full": {"2026-10-03": "2026-10-05T10:40:00Z"}}))
    assert w.load_first_full(path) == {"2026-10-03": datetime(2026, 10, 5, 10, 40, tzinfo=timezone.utc)}
    assert w.load_first_full(tmp_path / "missing.json") == {}


def test_snapshot_counts_sql(w, monkeypatch):
    seen = []
    monkeypatch.setattr(w, "trino", lambda sql: seen.append(sql) or [["2026-10-03", "1741"], ["__sentinel__", ""]])
    assert w.real_snapshot_counts(T0) == [("2026-10-03", 1741)]
    assert "count_if(NOT is_provisional)" in seen[0] and "rating_date >= DATE '2026-08-06'" in seen[0]
