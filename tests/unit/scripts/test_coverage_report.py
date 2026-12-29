import json
import re
import threading
from datetime import datetime, timezone

import pytest

from scripts import coverage_report as cr


FORBIDDEN = re.compile(r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|call)\b", re.I)


def test_every_statement_is_a_single_select():
    for sql in cr.all_sql():
        assert re.match(r"^\s*(select|with)\b", sql, re.I), sql[:60]
        assert ";" not in sql
        assert not FORBIDDEN.search(sql), sql[:120]


def test_marked_columns_are_aliased_in_sql():
    # mark_query selects q.<column>; an unaliased aggregate fails in Trino.
    assert " AS proxy " in cr._proxy_runs("transfermarkt")
    for column in cr.SECONDARY_COLUMNS:
        assert f" AS {column}" in cr.secondary_sql(cr.SECONDARY_SOURCES[0])
    for source in cr.MAIN_SOURCES:
        for column in cr.MAIN_COLUMNS:
            assert f"AS {column}" in source.sql


def test_bigint_seasons_are_cast_before_concatenation():
    for source in cr.SECONDARY_SOURCES:
        if "season" in source.scope_expr:
            assert re.search(r"CAST\(season\w* AS varchar\)", source.scope_expr), source.scope_expr


def test_espn_counts_live_espn_match_not_frozen_legacy_schedule():
    espn = next(source for source in cr.SECONDARY_SOURCES if source.name == "ESPN")
    assert espn.table == "espn_match"
    assert "FROM iceberg.bronze.espn_match" in cr.secondary_sql(espn)
    assert "competition_slug" in espn.scope_expr


def test_marked_csv_round_trip_and_empty_result():
    columns = ("a", "b")
    stdout = '"coverage_data","1","NULL"\n"coverage_data","2",""\n"coverage_end","coverage_end","coverage_end"\n'
    assert cr.parse_marked_csv(stdout, columns) == [{"a": "1", "b": None}, {"a": "2", "b": None}]
    assert cr.parse_marked_csv('"coverage_end","coverage_end","coverage_end"\n', columns) == []


@pytest.mark.parametrize("stdout", [
    "",
    '"coverage_data","1","2"\n',
    '"coverage_data","1"\n"coverage_end","coverage_end","coverage_end"\n',
])
def test_marked_csv_rejects_truncated_output(stdout):
    with pytest.raises(ValueError):
        cr.parse_marked_csv(stdout, ("a", "b"))


def test_transfermarkt_counts_players_of_the_daily_refresh_universe():
    sql = next(source.sql for source in cr.MAIN_SOURCES if source.name == "Transfermarkt")
    assert "FROM iceberg.bronze.transfermarkt_squad_memberships" in sql
    assert "transfermarkt_transfer_events" in sql and "transfermarkt_market_value_points" in sql
    assert "source = 'transfermarkt'" in sql
    assert "transfermarkt_core_pages_v1" not in "\n".join(cr.all_sql())


def test_sofascore_snapshot_seasons(tmp_path):
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"tournaments": [
        {"capture_key": "a", "seasons": [{"source_season_id": 1}, {"source_season_id": 2}]},
        {"capture_key": "b", "seasons": []},
    ]}))
    assert cr.sofascore_snapshot_seasons(path) == {"1", "2"}


def fake_run(results):
    def run(sql, columns):
        for marker, value in results.items():
            if marker in sql:
                if isinstance(value, Exception):
                    raise value
                return value
        raise AssertionError(f"unexpected sql {sql[:80]}")
    return run


def test_collect_and_render_isolates_failing_source(tmp_path):
    main_row = [{"denominator": "1000", "raw": "900", "parsed": "850", "new_raw_7d": "12",
                 "proxy_bytes_7d": str(2 * 2**30)}]
    snapshot_file = tmp_path / "s.json"
    snapshot_file.write_text(json.dumps({"tournaments": [{"seasons": [{"source_season_id": 7},
                                                                      {"source_season_id": 8}]}]}))
    run = fake_run({
        "sofascore_capture_manifest": [{**main_row[0], "season_ids": "7,99"}],
        "fotmob_ingest_manifest": main_row,
        "whoscored_match_ingest_manifest": RuntimeError("Access Denied: boom"),
        "transfermarkt_squad_memberships": [{"denominator": "2", "raw": "1", "parsed": "1",
                                             "new_raw_7d": "0", "proxy_bytes_7d": None}],
        "FROM iceberg.bronze.": [{"rows": "10", "scopes": "2", "last_ingested_at": "2026-12-14 01:00"}],
    })
    snapshot = cr.collect_snapshot(run=run, sofascore_snapshot=snapshot_file, git_sha="abc123",
                                   now=datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc))
    assert snapshot["main"]["WhoScored"]["error"] == "Access Denied: boom"
    assert snapshot["main"]["Transfermarkt"]["parsed"] == 1
    assert snapshot["sofascore_seasons"] == {"snapshot": 2, "with_schedule": 1}

    markdown = cr.render_markdown(snapshot)
    assert "# Покрытие Bronze — 2026-12-14 12:00 UTC" in markdown
    assert "`abc123`" in markdown
    assert "| SofaScore | завершённый матч | 1 000 | 900 | 90.0% | 850 | 85.0% | 12 | 2.00 GiB (≈$8) |" in markdown
    assert "| WhoScored | завершённый матч турнира класса A | ошибка: Access Denied: boom |" in markdown
    assert "| Transfermarkt | игрок (история карьеры) | 2 | 1 | 50.0% | 1 | 50.0% | 0 | нет данных |" in markdown
    assert "1 из 2 (50.0%)" in markdown
    assert "| ClubElo | `bronze.clubelo_rank_snapshot` | 10 | 2 дат рейтинга | 2026-12-14 01:00 |" in markdown


def test_main_renders_saved_snapshot(tmp_path, capsys):
    snapshot = {"generated_at": "2026-12-14 12:00 UTC", "git_sha": None, "main": {}, "secondary": {}}
    path = tmp_path / "s.json"
    path.write_text(json.dumps(snapshot))
    out = tmp_path / "r.md"
    assert cr.main(["--input", str(path), "--output", str(out)]) == 0
    assert out.read_text().startswith("# Покрытие Bronze — 2026-12-14 12:00 UTC")
    assert cr.main(["--print-sql"]) == 0
    assert "sofascore_capture_manifest" in capsys.readouterr().out


def _counting_run(seen):
    def run(sql, columns):
        seen.append(sql)
        if columns == ("proxy",):
            return [{"proxy": None}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]
    return run


def test_fotmob_is_queried_as_src_fotmob_not_airflow():
    # The FotMob load meter counts airflow-principal reads as blocking (norm N5).
    seen = []

    def run(sql, columns, *, identity=None):
        seen.append((sql, identity))
        return _counting_run([])(sql, columns)

    snapshot = cr.collect_snapshot(run=run, sofascore_snapshot=None)
    fotmob = [identity for sql, identity in seen if "fotmob_" in sql]
    assert fotmob == ["src_fotmob"]
    assert snapshot["main"]["FotMob"]["denominator"] == 1


def test_whoscored_denominator_is_class_a():
    from scrapers.whoscored.catalog import CLASS_A_TOURNAMENT_IDS

    sql = next(s.sql for s in cr.MAIN_SOURCES if s.name == "WhoScored")
    ids = re.search(r"tournament_id IN \(([^)]*)\)", sql).group(1)
    assert {int(x) for x in ids.split(",")} == set(CLASS_A_TOURNAMENT_IDS)


def test_host_trino_passes_identity_flag_only_when_requested(monkeypatch):
    calls = []

    class DummyResult:
        stdout = '"coverage_data","42"\n"coverage_end","coverage_end"\n'

    def fake_subprocess_run(cmd, **kwargs):
        calls.append(cmd)
        return DummyResult()

    monkeypatch.setattr(cr.subprocess, "run", fake_subprocess_run)

    assert cr.host_trino("SELECT 42 AS n", ("n",)) == [{"n": "42"}]
    assert calls[-1][:1] == [cr.TRINO_RO]
    assert "--identity" not in calls[-1]

    assert cr.host_trino("SELECT 42 AS n", ("n",), identity="src_sofascore") == [{"n": "42"}]
    assert calls[-1][:3] == [cr.TRINO_RO, "--identity", "src_sofascore"]


def test_collect_snapshot_uses_source_identities_for_metered_sources(tmp_path):
    snapshot_file = tmp_path / "snapshot.json"
    snapshot_file.write_text(json.dumps({"tournaments": [{"seasons": [{"source_season_id": 7}]}]}))
    seen = []

    def run(sql, columns, *, identity=None):
        seen.append((sql, identity))
        if columns == ("proxy",):
            return [{"proxy": None}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    cr.collect_snapshot(run=run, sofascore_snapshot=snapshot_file)

    # Seasons are a column of the one SofaScore query.
    sofascore_identities = [ident for sql, ident in seen if "sofascore_" in sql]
    assert sofascore_identities == ["src_sofascore"]

    clubelo_identities = [ident for sql, ident in seen if "clubelo_rank_snapshot" in sql]
    assert clubelo_identities == ["src_clubelo"]

    fotmob_identities = [ident for sql, ident in seen if "fotmob_" in sql]
    assert fotmob_identities == ["src_fotmob"]

    other_identities = [
        ident for sql, ident in seen
        if "sofascore_" not in sql and "clubelo_rank_snapshot" not in sql and "fotmob_" not in sql
    ]
    assert other_identities and all(ident is None for ident in other_identities)


def test_sofifa_queries_v2_sofifa_player_and_falls_back_only_on_missing_table():
    # Case 1: v2 sofifa_player exists -> reported directly with ростеров FIFA.
    seen_v2 = []

    def run_v2(sql, columns):
        seen_v2.append(sql)
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "sofifa_player " in sql or "sofifa_player\n" in sql or sql.endswith("sofifa_player"):
            return [{"rows": "18998", "scopes": "1", "last_ingested_at": "2026-12-26 12:00"}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_v2 = cr.collect_snapshot(run=run_v2, sofascore_snapshot=None)
    assert snap_v2["secondary"]["SoFIFA"]["table"] == "bronze.sofifa_player"
    assert snap_v2["secondary"]["SoFIFA"]["scope_label"] == "ростеров FIFA"
    assert snap_v2["secondary"]["SoFIFA"]["rows"] == 18998

    # Case 2: v2 table not yet created (TABLE_NOT_FOUND) -> falls back to legacy sofifa_player_ratings.
    def run_fallback(sql, columns):
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "iceberg.bronze.sofifa_player" in sql and "sofifa_player_ratings" not in sql:
            raise RuntimeError("TABLE_NOT_FOUND: Table 'iceberg.bronze.sofifa_player' does not exist")
        if "iceberg.bronze.sofifa_player_ratings" in sql:
            return [{"rows": "12562", "scopes": "20", "last_ingested_at": "2026-07-02 00:00"}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_fb = cr.collect_snapshot(run=run_fallback, sofascore_snapshot=None)
    assert snap_fb["secondary"]["SoFIFA"]["table"] == "bronze.sofifa_player_ratings"
    assert snap_fb["secondary"]["SoFIFA"]["scope_label"] == "изданий FIFA (legacy)"
    assert snap_fb["secondary"]["SoFIFA"]["rows"] == 12562

    # Case 3: non-missing-table error (Access Denied) MUST surface as error, not silently fallback.
    def run_denied(sql, columns):
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "iceberg.bronze.sofifa_player" in sql and "sofifa_player_ratings" not in sql:
            raise RuntimeError("Access Denied: iceberg.bronze.sofifa_player")
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_denied = cr.collect_snapshot(run=run_denied, sofascore_snapshot=None)
    assert "error" in snap_denied["secondary"]["SoFIFA"]
    assert "Access Denied" in snap_denied["secondary"]["SoFIFA"]["error"]


def test_main_sql_counts_each_target_once_and_ignores_null_and_foreign_ids():
    duckdb = pytest.importorskip("duckdb")
    sql = cr._main_sql(
        "SELECT DISTINCT id FROM (VALUES ('1'), ('2'), ('3'), ('4'), (NULL)) t(id)",
        "SELECT id, min(first_at) AS first_at FROM (VALUES "
        "('1', TIMESTAMP '2026-12-25 00:00:00'), ('1', TIMESTAMP '2026-12-01 00:00:00'), "
        "('2', TIMESTAMP '2026-12-01 00:00:00'), ('9', TIMESTAMP '2026-12-25 00:00:00'), "
        "(NULL, TIMESTAMP '2026-12-25 00:00:00')) t(id, first_at) GROUP BY id",
        "SELECT DISTINCT id FROM (VALUES ('2'), ('3'), ('8'), (NULL)) t(id)",
        "SELECT 42 AS proxy",
        week="TIMESTAMP '2026-12-20 00:00:00'",
        extra=(("note", "SELECT 'x'"),),
    )
    row = duckdb.sql(sql).fetchone()
    # A raw first seen on 01.12 is not new even if it was re-fetched later.
    assert row == (5, 2, 2, 0, 42, "x")


def test_main_sql_new_raw_uses_first_fetch_inside_the_week():
    duckdb = pytest.importorskip("duckdb")
    sql = cr._main_sql(
        "SELECT DISTINCT id FROM (VALUES ('1'), ('2')) t(id)",
        "SELECT id, first_at FROM (VALUES ('1', TIMESTAMP '2026-12-25 00:00:00'), "
        "('2', TIMESTAMP '2026-12-01 00:00:00')) t(id, first_at)",
        "SELECT id FROM (VALUES ('1')) t(id)",
        "SELECT NULL AS proxy",
        week="TIMESTAMP '2026-12-20 00:00:00'",
    )
    assert duckdb.sql(sql).fetchone() == (2, 2, 1, 1, None)


def test_collect_snapshot_runs_queries_in_parallel_and_keeps_report_order():
    # 10 queries: pairs pass only when two of them are in flight together.
    barrier = threading.Barrier(2, timeout=10)

    def run(sql, columns):
        barrier.wait()  # breaks (and fails every source) if queries run one by one
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snapshot = cr.collect_snapshot(run=run, sofascore_snapshot=None)
    assert list(snapshot["main"]) == [source.name for source in cr.MAIN_SOURCES]
    assert list(snapshot["secondary"]) == [source.name for source in cr.SECONDARY_SOURCES]
    assert all("error" not in item for item in snapshot["main"].values())
    assert all("error" not in item for item in snapshot["secondary"].values())
