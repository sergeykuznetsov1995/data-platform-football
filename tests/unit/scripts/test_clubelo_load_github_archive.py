"""Unit tests for scripts/clubelo_load_github_archive.py (#2567) — no Trino, no network."""

from __future__ import annotations

import ast
import datetime as dt
import hashlib
import importlib.util
import re
import sys
from pathlib import Path

import pyarrow as pa
import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / "scripts" / "clubelo_load_github_archive.py"
INGESTED = dt.datetime(2026, 12, 7, 12, 30, 0, 123456, tzinfo=dt.timezone.utc)


def _load_module():
    spec = importlib.util.spec_from_file_location(
        "clubelo_load_github_archive", _SCRIPT_PATH
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["clubelo_load_github_archive"] = mod
    spec.loader.exec_module(mod)
    return mod


SAMPLE_CSV = (
    "date,club,country,elo\n"
    "2000-07-01,Arsenal,ENG,1812.34\n"
    "2025-06-01,Arsenal,ENG,1997.35\n"
    "2025-06-01,Bayern Munich,GER,1915.85\n"
    "2025-06-15,Arsenal,ENG,2005.11\n"
    "2026-09-01,Arsenal,ENG,2025.01\n"
)


class FakeTrinoManager:
    def __init__(self, responses):
        self.responses = list(responses)
        self.queries = []
        self.closed = False

    def execute_query(self, sql):
        self.queries.append(sql)
        return self.responses.pop(0)

    def close(self):
        self.closed = True


class FakeWriter:
    def __init__(self, initial_dates=()):
        self.created = []
        self.writes = []
        self.dates = list(initial_dates)

    def ensure_table(self, database, table, schema):
        self.created.append((database, table, schema))

    def scan_keys(self, database, table, columns):
        assert (database, table, tuple(columns)) == (
            "bronze",
            "clubelo_github_elo_archive",
            ("rating_date",),
        )
        return pa.table({"rating_date": pa.array(self.dates, type=pa.date32())})

    def commit_batch(self, rows, spec):
        self.writes.append((rows, spec))
        self.dates = [r["rating_date"] for r in rows]
        return len(rows)


def test_parse_filters_strictly_at_cutoff_and_types_columns(tmp_path):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    csv_file.write_text(SAMPLE_CSV, encoding="utf-8")

    table, summary = mod.parse_and_validate_csv(csv_file, INGESTED, verify_pin=False)
    assert table.schema == mod.SCHEMA
    assert table.num_rows == 3
    assert summary["total_rows"] == 5
    assert summary["kept_rows"] == 3
    assert summary["skipped_rows"] == 2
    assert summary["dates"] == 2
    assert summary["first_date"] == dt.date(2000, 7, 1)
    assert summary["last_date"] == dt.date(2025, 6, 1)
    assert summary["clubs"] == 2
    assert summary["countries"] == 2

    rows = table.to_pylist()
    assert [r["rating_date"] for r in rows] == [
        dt.date(2000, 7, 1),
        dt.date(2025, 6, 1),
        dt.date(2025, 6, 1),
    ]
    assert rows[0]["elo"] == pytest.approx(1812.34)
    assert rows[0]["model_version"] == "api-legacy-mirror"
    assert rows[0]["_source"] == "clubelo_github_xgabora"
    assert rows[0]["_batch_id"] == "clubelo-xgabora-archive-20261207"
    assert rows[0]["_ingested_at"] == dt.datetime(2026, 12, 7, 12, 30, 0, 123456)
    assert rows[0]["source_repo"] == "xgabora/Club-Football-Match-Data"
    assert rows[0]["source_commit"] == mod.SOURCE_COMMIT
    assert rows[0]["source_file_sha256"] == hashlib.sha256(
        SAMPLE_CSV.encode("utf-8")
    ).hexdigest()


@pytest.mark.parametrize(
    "bad_csv,match",
    [
        ("date,team,country,elo\n2020-01-01,Arsenal,ENG,1800.0\n", "unexpected header"),
        ("date,club,country,elo\n2020-01-01,,ENG,1800.0\n", "blank club or country"),
        ("date,club,country,elo\n2020-01-01,Arsenal,ENG,nan\n", "out-of-range Elo"),
        ("date,club,country,elo\n2020-01-01,Arsenal,ENG,inf\n", "out-of-range Elo"),
        ("date,club,country,elo\n2020-01-01,Arsenal,ENG,-10\n", "out-of-range Elo"),
        ("date,club,country,elo\nnot-a-date,Arsenal,ENG,1800.0\n", "invalid ISO date"),
        (
            "date,club,country,elo\n"
            "2020-01-01,Arsenal,ENG,1800.0\n"
            "2020-01-01,Arsenal,ENG,1801.0\n",
            "duplicate",
        ),
        (
            "date,club,country,elo\n2025-06-15,Arsenal,ENG,2000.0\n",
            "0 rows remain",
        ),
    ],
)
def test_parse_fails_closed_on_bad_input(tmp_path, bad_csv, match):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    csv_file.write_text(bad_csv, encoding="utf-8")
    with pytest.raises(ValueError, match=match):
        mod.parse_and_validate_csv(csv_file, INGESTED, verify_pin=False)


def test_parse_rejects_unpinned_file_by_default(tmp_path):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    csv_file.write_text(SAMPLE_CSV, encoding="utf-8")
    with pytest.raises(ValueError, match="expected .* bytes"):
        mod.parse_and_validate_csv(csv_file, INGESTED)


def test_parse_rejects_sha256_mismatch_with_matching_size(tmp_path, monkeypatch):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    raw = SAMPLE_CSV.encode("utf-8")
    csv_file.write_bytes(raw)
    monkeypatch.setattr(mod, "EXPECTED_FILE_BYTES", len(raw))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        mod.parse_and_validate_csv(csv_file, INGESTED)


def test_load_dry_run_does_not_connect(tmp_path, monkeypatch, capsys):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    raw = SAMPLE_CSV.encode("utf-8")
    csv_file.write_bytes(raw)
    monkeypatch.setattr(mod, "EXPECTED_FILE_BYTES", len(raw))
    monkeypatch.setattr(
        mod, "EXPECTED_FILE_SHA256", hashlib.sha256(raw).hexdigest()
    )
    monkeypatch.setattr(mod, "EXPECTED_TOTAL_ROWS", 5)
    monkeypatch.setattr(mod, "EXPECTED_KEPT_ROWS", 3)
    monkeypatch.setattr(mod, "EXPECTED_SKIPPED_ROWS", 2)
    monkeypatch.setattr(mod, "EXPECTED_DATES", 2)
    monkeypatch.setattr(mod, "EXPECTED_CLUBS", 2)
    monkeypatch.setattr(mod, "EXPECTED_COUNTRIES", 2)
    monkeypatch.setattr(mod, "MIN_ROWS_PER_DATE", 1)
    monkeypatch.setattr(
        mod, "_build_writer", lambda: pytest.fail("dry-run must not connect")
    )

    rc = mod.main(["load", "--csv", str(csv_file), "--dry-run"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "kept=3 skipped_post_cutoff=2" in out
    assert "dry-run: would create iceberg.bronze.clubelo_github_elo_archive" in out


def test_load_archive_refuses_non_empty_table(tmp_path, capsys):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    csv_file.write_text(SAMPLE_CSV, encoding="utf-8")
    table, summary = mod.parse_and_validate_csv(csv_file, INGESTED, verify_pin=False)

    writer = FakeWriter(initial_dates=[dt.date(2000, 7, 1)] * 3)

    rc = mod.load_archive(writer, table, summary)
    assert rc == 1
    assert writer.writes == []
    assert "already has 3 rows" in capsys.readouterr().err


def test_load_archive_writes_single_bulk_arrow_snapshot(tmp_path):
    mod = _load_module()
    csv_file = tmp_path / "EloRatings.csv"
    csv_file.write_text(SAMPLE_CSV, encoding="utf-8")
    table, summary = mod.parse_and_validate_csv(csv_file, INGESTED, verify_pin=False)

    writer = FakeWriter()

    rc = mod.load_archive(writer, table, summary)
    assert rc == 0
    assert len(writer.created) == 1
    assert writer.created[0][:2] == ("bronze", "clubelo_github_elo_archive")
    assert len(writer.writes) == 1
    rows, spec = writer.writes[0]
    assert (spec.database, spec.table, spec.mode, spec.source, spec.batch_id) == (
        "bronze",
        "clubelo_github_elo_archive",
        "append",
        "clubelo",
        mod.BATCH_ID,
    )
    assert len(rows) == 3


def test_verify_archive_pass_and_fail_cases(capsys):
    mod = _load_module()
    good_responses = [
        [
            (
                mod.EXPECTED_KEPT_ROWS,
                mod.EXPECTED_DATES,
                mod.FIRST_DATE,
                mod.LAST_DATE,
                mod.EXPECTED_CLUBS,
                mod.EXPECTED_COUNTRIES,
                0,
                [mod.MODEL_VERSION],
                [mod.SOURCE],
                [mod.BATCH_ID],
                [mod.SOURCE_COMMIT],
                [mod.EXPECTED_FILE_SHA256],
            )
        ],
        [(397, 459)],
        [(0,)],
        [(123456789, "append", {"dpf.source": "clubelo"})],
        [(1921.98,)],
        [(1921.98,)],
        [(1945.49,)],
        [(1945.49,)],
        [(1997.35,)],
        [(1997.35,)],
    ]
    writer = FakeTrinoManager(good_responses)
    assert mod.verify_archive(writer) == 0
    assert capsys.readouterr().err == ""

    # Missing dpf.source stamp or parity mismatch must fail closed.
    bad_responses = [list(r) for r in good_responses]
    bad_responses[3] = [(123456789, "append", {})]
    bad_responses[4] = [(1900.00,)]
    bad_writer = FakeTrinoManager(bad_responses)
    assert mod.verify_archive(bad_writer) == 1
    err = capsys.readouterr().err
    assert "dpf.source=None" in err
    assert "parity" in err


def test_script_has_no_destructive_sql_and_uses_clubelo_writer():
    source = _SCRIPT_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    string_literals = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    # Skip module docstring (first statement) when scanning executable SQL literals.
    doc = ast.get_docstring(tree, clean=False)
    exec_strings = [s for s in string_literals if s != doc]
    forbidden = re.compile(
        r"\b(DELETE|DROP|TRUNCATE|UPDATE|MERGE|ALTER|INSERT)\b", re.IGNORECASE
    )
    for lit in exec_strings:
        assert not forbidden.search(lit), f"forbidden SQL keyword in literal: {lit!r}"

    # Must use ClubEloIcebergWriter (src_clubelo + dpf.source=clubelo) and no raw network I/O.
    assert "ClubEloIcebergWriter" in source
    assert "urllib" not in source
    assert "requests" not in source
