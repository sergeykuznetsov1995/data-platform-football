import json
import re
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
            assert "CAST(season AS varchar)" in source.scope_expr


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


def test_transfermarkt_counts_only_target_editions():
    targets = {("GB1", "2025"), ("GB1", "2024"), ("ES1", "2025")}
    rows = [
        {"competition_id": "GB1", "edition_id": "2025", "has_raw": "1", "has_parsed": "1",
         "recent_raw": "1", "older_raw": "1"},
        {"competition_id": "GB1", "edition_id": "2024", "has_raw": "1", "has_parsed": "0",
         "recent_raw": "1", "older_raw": "0"},
        {"competition_id": "XX9", "edition_id": "2025", "has_raw": "1", "has_parsed": "1",
         "recent_raw": "1", "older_raw": "0"},
    ]
    assert cr.transfermarkt_counts(targets, rows) == {
        "denominator": 3, "raw": 2, "parsed": 1, "new_raw_7d": 1,
    }


def test_transfermarkt_targets_from_versioned_tsv():
    targets = cr.transfermarkt_targets()
    assert ("GB1", next(e for c, e in targets if c == "GB1")) in targets
    assert all(edition.isdigit() for _, edition in targets)
    assert len(targets) > 547  # every live core competition has at least its current edition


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
        "sofascore_capture_manifest": main_row,
        "CAST(CAST(season_id": [{"season_id": "7"}],
        "fotmob_ingest_manifest": main_row,
        "whoscored_match_ingest_manifest": RuntimeError("Access Denied: boom"),
        "transfermarkt_core_pages_v1": [{"competition_id": "GB1", "edition_id": "2025", "has_raw": "1",
                                         "has_parsed": "1", "recent_raw": "0", "older_raw": "1"}],
        "source = 'transfermarkt'": [{"proxy": None}],
        "FROM iceberg.bronze.": [{"rows": "10", "scopes": "2", "last_ingested_at": "2026-12-14 01:00"}],
    })
    snapshot = cr.collect_snapshot(run=run, tm_targets={("GB1", "2025"), ("GB1", "2024")},
                                   sofascore_snapshot=snapshot_file, git_sha="abc123",
                                   now=datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc), include_fotmob=True)
    assert snapshot["main"]["WhoScored"]["error"] == "Access Denied: boom"
    assert snapshot["main"]["Transfermarkt"]["parsed"] == 1
    assert snapshot["sofascore_seasons"] == {"snapshot": 2, "with_schedule": 1}

    markdown = cr.render_markdown(snapshot)
    assert "# Покрытие Bronze — 2026-12-14 12:00 UTC" in markdown
    assert "`abc123`" in markdown
    assert "| SofaScore | завершённый матч | 1 000 | 900 | 90.0% | 850 | 85.0% | 12 | 2.00 GiB (≈$8) |" in markdown
    assert "| WhoScored | завершённый матч турнира класса A | ошибка: Access Denied: boom |" in markdown
    assert "| Transfermarkt | издание соревнования (live core) | 2 | 1 | 50.0% | 1 | 50.0% | 0 | нет данных |" in markdown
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
        if "transfermarkt_core_pages_v1" in sql:
            return []
        if columns == ("proxy",):
            return [{"proxy": None}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]
    return run


def test_fotmob_is_not_queried_by_default_n5_load_meter():
    seen = []
    snapshot = cr.collect_snapshot(run=_counting_run(seen), tm_targets=set(), sofascore_snapshot=None)
    assert not any("fotmob" in sql for sql in seen)
    assert "skipped" in snapshot["main"]["FotMob"]
    assert "| FotMob | завершённый матч | пропущено: чтение под airflow нарушает норму N5" in cr.render_markdown(snapshot)


def test_include_fotmob_opts_in():
    seen = []
    snapshot = cr.collect_snapshot(run=_counting_run(seen), tm_targets=set(), sofascore_snapshot=None,
                                   include_fotmob=True)
    assert any("fotmob_ingest_manifest" in sql for sql in seen)
    assert snapshot["main"]["FotMob"]["denominator"] == 1


def test_whoscored_denominator_is_class_a_and_parsed_counts_legacy_events():
    from scrapers.whoscored.catalog import CLASS_A_TOURNAMENT_IDS

    sql = next(s.sql for s in cr.MAIN_SOURCES if s.name == "WhoScored")
    ids = re.search(r"tournament_id IN \(([^)]*)\)", sql).group(1)
    assert {int(x) for x in ids.split(",")} == set(CLASS_A_TOURNAMENT_IDS)
    assert "FROM iceberg.bronze.whoscored_events" in sql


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
        if "transfermarkt_core_pages_v1" in sql:
            return []
        if columns == ("proxy",):
            return [{"proxy": None}]
        if columns == ("season_id",):
            return [{"season_id": "7"}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    cr.collect_snapshot(run=run, tm_targets=set(), sofascore_snapshot=snapshot_file)

    sofascore_identities = [ident for sql, ident in seen if "sofascore_" in sql]
    assert sofascore_identities == ["src_sofascore", "src_sofascore"]

    clubelo_identities = [ident for sql, ident in seen if "clubelo_rank_snapshot" in sql]
    assert clubelo_identities == ["src_clubelo"]

    other_identities = [
        ident for sql, ident in seen if "sofascore_" not in sql and "clubelo_rank_snapshot" not in sql
    ]
    assert other_identities and all(ident is None for ident in other_identities)


def test_sofifa_queries_v2_sofifa_player_and_falls_back_only_on_missing_table():
    # Case 1: v2 sofifa_player exists -> reported directly with ростеров FIFA.
    seen_v2 = []

    def run_v2(sql, columns):
        seen_v2.append(sql)
        if "transfermarkt_core_pages_v1" in sql:
            return []
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "sofifa_player " in sql or "sofifa_player\n" in sql or sql.endswith("sofifa_player"):
            return [{"rows": "18998", "scopes": "1", "last_ingested_at": "2026-12-26 12:00"}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_v2 = cr.collect_snapshot(run=run_v2, tm_targets=set(), sofascore_snapshot=None)
    assert snap_v2["secondary"]["SoFIFA"]["table"] == "bronze.sofifa_player"
    assert snap_v2["secondary"]["SoFIFA"]["scope_label"] == "ростеров FIFA"
    assert snap_v2["secondary"]["SoFIFA"]["rows"] == 18998

    # Case 2: v2 table not yet created (TABLE_NOT_FOUND) -> falls back to legacy sofifa_player_ratings.
    def run_fallback(sql, columns):
        if "transfermarkt_core_pages_v1" in sql:
            return []
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "iceberg.bronze.sofifa_player" in sql and "sofifa_player_ratings" not in sql:
            raise RuntimeError("TABLE_NOT_FOUND: Table 'iceberg.bronze.sofifa_player' does not exist")
        if "iceberg.bronze.sofifa_player_ratings" in sql:
            return [{"rows": "12562", "scopes": "20", "last_ingested_at": "2026-07-02 00:00"}]
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_fb = cr.collect_snapshot(run=run_fallback, tm_targets=set(), sofascore_snapshot=None)
    assert snap_fb["secondary"]["SoFIFA"]["table"] == "bronze.sofifa_player_ratings"
    assert snap_fb["secondary"]["SoFIFA"]["scope_label"] == "изданий FIFA (legacy)"
    assert snap_fb["secondary"]["SoFIFA"]["rows"] == 12562

    # Case 3: non-missing-table error (Access Denied) MUST surface as error, not silently fallback.
    def run_denied(sql, columns):
        if "transfermarkt_core_pages_v1" in sql:
            return []
        if columns == ("proxy",):
            return [{"proxy": None}]
        if "iceberg.bronze.sofifa_player" in sql and "sofifa_player_ratings" not in sql:
            raise RuntimeError("Access Denied: iceberg.bronze.sofifa_player")
        if columns == cr.SECONDARY_COLUMNS:
            return [{"rows": "1", "scopes": "1", "last_ingested_at": None}]
        return [{column: "1" for column in columns}]

    snap_denied = cr.collect_snapshot(run=run_denied, tm_targets=set(), sofascore_snapshot=None)
    assert "error" in snap_denied["secondary"]["SoFIFA"]
    assert "Access Denied" in snap_denied["secondary"]["SoFIFA"]["error"]
