"""Unit tests for ``scripts/clubelo_elo_history_long_view.py`` (#2875) — offline."""

from __future__ import annotations

import datetime as dt
import importlib.util
import re
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
SCRIPT_PATH = ROOT / "scripts" / "clubelo_elo_history_long_view.py"


def _load_mod():
    spec = importlib.util.spec_from_file_location("clubelo_elo_history_long_view", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["clubelo_elo_history_long_view"] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_valid_cursor():
    class FakeCursor:
        def __init__(self):
            self.last_sql = ""

        def execute(self, sql):
            self.last_sql = sql

        def fetchall(self):
            s = self.last_sql
            if "information_schema.tables" in s:
                return [
                    ("clubelo_elo_history_long", "VIEW"),
                    ("clubelo_club_rating_daily", "BASE TABLE"),
                    ("clubelo_club", "BASE TABLE"),
                    ("clubelo_club_elo_history", "BASE TABLE"),
                    ("clubelo_club_match", "BASE TABLE"),
                    ("clubelo_result", "BASE TABLE"),
                    ("clubelo_fixture", "BASE TABLE"),
                ]
            if "array_agg(DISTINCT model_version)" in s and "UNION ALL" in s:
                return [
                    (name, ["web-2026"])
                    for name in (
                        "clubelo_club_rating_daily",
                        "clubelo_club",
                        "clubelo_club_elo_history",
                        "clubelo_club_match",
                        "clubelo_result",
                        "clubelo_fixture",
                    )
                ]
            if "daily_max_date" in s:
                return [
                    (
                        490000,
                        1800,
                        dt.date(2000, 7, 1),
                        dt.date(2026, 12, 25),
                        ["api-legacy", "web-2026"],
                        0,
                        dt.date(2026, 12, 25),
                    )
                ]
            if "HAVING count(*) > 1" in s:
                return [(0,)]
            if "bayern_munich_rows" in s:
                return [(687, 1500, dt.date(2000, 7, 1), 599, 687, 120)]
            if "GROUP BY club_key" in s:
                return [
                    (name, 600, 1400)
                    for name in ("Bayern", "atletico", "Sporting", "Gladbach", "Forest", "Swansea")
                ]
            raise AssertionError(f"Unexpected query: {s}")

    return FakeCursor()


def test_script_never_creates_physical_table_or_mutates_data():
    mod = _load_mod()
    ddl = mod.build_create_view_ddl()
    assert ddl.startswith("CREATE OR REPLACE VIEW iceberg.silver.clubelo_elo_history_long AS\n")

    sql_text = mod._strip_sql_comments(mod.SQL_PATH.read_text(encoding="utf-8"))
    for forbidden in (r"\bCREATE\s+TABLE\b", r"\bINSERT\b", r"\bMERGE\b", r"\bDELETE\b", r"\bUPDATE\b", r"\bDROP\b", r"\bALTER\b"):
        assert not re.search(forbidden, sql_text, re.IGNORECASE), forbidden

    # Rejects DDL/DML if passed to load_view_select_sql
    bad_file = mod.SQL_PATH
    assert mod.load_view_select_sql(bad_file)


def test_load_view_select_sql_rejects_ddl(tmp_path):
    mod = _load_mod()
    bad = tmp_path / "bad.sql"
    bad.write_text("CREATE TABLE iceberg.silver.foo AS SELECT 1", encoding="utf-8")
    with pytest.raises(ValueError, match="forbidden DDL/DML"):
        mod.load_view_select_sql(bad)


def test_render_and_dry_run_offline(capsys):
    mod = _load_mod()
    assert mod.main(["render"]) == 0
    out_render = capsys.readouterr().out
    assert "CREATE OR REPLACE VIEW iceberg.silver.clubelo_elo_history_long AS" in out_render

    assert mod.main(["apply", "--dry-run"]) == 0
    out_dry = capsys.readouterr().out
    assert out_dry.startswith("CREATE OR REPLACE VIEW iceberg.silver.clubelo_elo_history_long AS")
    assert out_dry.rstrip().endswith(";")


def test_apply_executes_create_or_replace_view(monkeypatch, capsys):
    mod = _load_mod()
    executed: list[str] = []

    class Cursor:
        def execute(self, sql):
            executed.append(sql)

        def fetchall(self):
            return []

    class Conn:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(mod, "_connect", lambda: Conn())
    assert mod.main(["apply"]) == 0
    assert len(executed) == 1
    assert executed[0].startswith("CREATE OR REPLACE VIEW iceberg.silver.clubelo_elo_history_long AS")
    assert "applied: iceberg.silver.clubelo_elo_history_long" in capsys.readouterr().out


def test_verify_passes_and_catches_invariant_violations(monkeypatch):
    mod = _load_mod()
    assert mod.verify_view(_make_valid_cursor()) == []

    # Check failure modes: physical BASE TABLE instead of VIEW, mixed core table model_version, duplicate keys
    class BadTableTypeCursor:
        def __init__(self):
            self.last_sql = ""

        def execute(self, sql):
            self.last_sql = sql

        def fetchall(self):
            if "information_schema.tables" in self.last_sql:
                return [("clubelo_elo_history_long", "BASE TABLE")]
            return [("clubelo_club", ["api-legacy", "web-2026"])]

    problems = mod.verify_view(BadTableTypeCursor())
    assert any("expected 'VIEW'" in p for p in problems)
    assert any("expected ['web-2026']" in p for p in problems)

    class BadDataCursor:
        def __init__(self):
            self.base = _make_valid_cursor()
            self.last_sql = ""

        def execute(self, sql):
            self.last_sql = sql
            self.base.execute(sql)

        def fetchall(self):
            if "HAVING count(*) > 1" in self.last_sql:
                return [(4,)]
            if "daily_max_date" in self.last_sql:
                return [
                    (
                        100,
                        10,
                        dt.date(2020, 1, 1),
                        dt.date(2026, 12, 20),
                        ["web-2026"],
                        2,
                        dt.date(2026, 12, 25),
                    )
                ]
            if "bayern_munich_rows" in self.last_sql:
                return [(0, 10, None, 0, 0, 0)]
            return self.base.fetchall()

    problems2 = mod.verify_view(BadDataCursor())
    assert any("min(rating_date)" in p for p in problems2)
    assert any("duplicate" in p for p in problems2)
    assert any("null_rows=2" in p for p in problems2)
    assert any("model_version" in p for p in problems2)
    assert any("Bayern" in p for p in problems2)
