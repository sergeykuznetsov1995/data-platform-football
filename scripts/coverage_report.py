#!/usr/bin/env python3
"""Bronze coverage report (#2673): one table of collected history per source.

Read-only. ``--host-read-only`` runs SELECT queries through the host wrapper
``/root/.claude/bin/trino-ro.sh`` and saves a JSON snapshot; ``--input`` renders
a saved snapshot offline. A failing source is reported as an error row and does
not stop the other sources.

Definitions (main sources):
  target   - units the source should eventually have (finished matches or,
             for Transfermarkt, live-core competition editions from the TSV);
  raw      - target units with at least one saved raw response;
  parsed   - target units published to typed Bronze;
  new 7d   - target units whose first raw response was saved in the last 7 days;
  proxy 7d - paid proxy bytes in the last 7 days.

FotMob is skipped by default: the FotMob Trino load meter counts any SELECT on
FotMob tables by the ``airflow`` principal (which trino-ro.sh uses) as a blocking
operation of norm N5 (docs/operations/fotmob-load-meter.md). ``--include-fotmob``
opts in explicitly, e.g. with the owner's consent for that UTC day.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import inspect
import io
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

TRINO_RO = "/root/.claude/bin/trino-ro.sh"
# Sources whose Trino reads are metered against the reader principal (norm N5).
N5_METERED_SOURCES = frozenset({"FotMob"})
N5_SKIP_NOTE = "пропущено: чтение под airflow нарушает норму N5 измерителя FotMob (--include-fotmob)"
SOFASCORE_SNAPSHOT = Path("/root/sofascore-runtime/all-men/snapshot.json")
USD_PER_GIB = 4.0  # same estimate as /root/watchdog/status_page.py
MARK_DATA = "coverage_data"
MARK_END = "coverage_end"
WEEK = "current_timestamp - INTERVAL '7' DAY"
# ISO-8601 UTC text, for manifests that store fetched_at as varchar.
WEEK_ISO = "to_iso8601(current_timestamp AT TIME ZONE 'UTC' - INTERVAL '7' DAY)"
MAIN_COLUMNS = ("denominator", "raw", "parsed", "new_raw_7d", "proxy_bytes_7d")


def _main_sql(target: str, raw: str, parsed: str, proxy: str, week: str = WEEK) -> str:
    """Counts of target units; ``raw`` yields (id, first_at), ``parsed`` yields id."""
    return f"""
WITH d AS ({target}),
r AS ({raw}),
p AS ({parsed})
SELECT
  (SELECT count(*) FROM d) AS denominator,
  (SELECT count(*) FROM r WHERE id IN (SELECT id FROM d)) AS raw,
  (SELECT count(*) FROM p WHERE id IN (SELECT id FROM d)) AS parsed,
  (SELECT count(*) FROM r WHERE first_at >= {week} AND id IN (SELECT id FROM d)) AS new_raw_7d,
  ({proxy}) AS proxy_bytes_7d
""".strip()


def _proxy_runs(source: str) -> str:
    return ("SELECT sum(provider_metered_bytes) AS proxy FROM iceberg.ops.proxy_traffic_runs "
            f"WHERE source = '{source}' AND run_date >= current_date - INTERVAL '7' DAY")


def _whoscored_class_a_sql() -> str:
    """Class-A tournaments: the only ones whose match pages carry Opta events."""
    from scrapers.whoscored.catalog import CLASS_A_TOURNAMENT_IDS

    return ", ".join(str(tid) for tid in sorted(CLASS_A_TOURNAMENT_IDS))


@dataclass(frozen=True)
class MainSource:
    name: str
    unit: str
    sql: str
    identity: str | None = None


MAIN_SOURCES = (
    MainSource(
        "SofaScore", "завершённый матч",
        _main_sql(
            "SELECT DISTINCT CAST(game_id AS varchar) AS id FROM iceberg.bronze.sofascore_schedule "
            "WHERE status_type = 'finished'",
            "SELECT CAST(target_id AS varchar) AS id, min(fetched_at) AS first_at "
            "FROM iceberg.ops.sofascore_capture_manifest "
            "WHERE target_type = 'event' AND raw_blob_key <> '' GROUP BY 1",
            "SELECT DISTINCT CAST(match_id AS varchar) AS id "
            "FROM iceberg.bronze.sofascore_match_capture_status WHERE capture_complete",
            _proxy_runs("sofascore"),
            week=WEEK_ISO,
        ),
        identity="src_sofascore",
    ),
    MainSource(
        "FotMob", "завершённый матч",
        _main_sql(
            "SELECT DISTINCT CAST(match_id AS varchar) AS id FROM iceberg.bronze.fotmob_matches_current "
            "WHERE finished AND NOT coalesce(cancelled, false)",
            "SELECT CAST(entity_id AS varchar) AS id, min(fetched_at) AS first_at "
            "FROM iceberg.bronze.fotmob_ingest_manifest "
            "WHERE target_type = 'match' AND raw_uri IS NOT NULL GROUP BY 1",
            "SELECT DISTINCT CAST(entity_id AS varchar) AS id FROM iceberg.bronze.fotmob_ingest_manifest "
            "WHERE target_type = 'match' AND status IN ('success', 'not_modified')",
            "SELECT sum(proxy_bytes) FROM iceberg.bronze.fotmob_ingest_manifest "
            f"WHERE fetched_at >= {WEEK}",
        ),
    ),
    MainSource(
        "WhoScored", "завершённый матч турнира класса A",
        _main_sql(
            "SELECT DISTINCT CAST(game_id AS varchar) AS id FROM iceberg.bronze.whoscored_schedule "
            f"WHERE CAST(status AS varchar) = '6' AND tournament_id IN ({_whoscored_class_a_sql()})",
            "SELECT CAST(game_id AS varchar) AS id, min(fetched_at) AS first_at "
            "FROM iceberg.bronze.whoscored_match_ingest_manifest WHERE raw_uri IS NOT NULL GROUP BY 1",
            # Typed events of any batch: legacy top-5 history (before the raw
            # store) is published Bronze too, though it has no raw to replay.
            "SELECT DISTINCT CAST(game_id AS varchar) AS id FROM iceberg.bronze.whoscored_events",
            "SELECT sum(paid_bytes) FROM iceberg.bronze.whoscored_match_ingest_manifest "
            f"WHERE fetched_at >= {WEEK}",
        ),
    ),
)

TM_UNIT = "издание соревнования (live core)"
TM_PAGES_SQL = f"""
SELECT competition_id, edition_id,
  max(CASE WHEN source_capture_id IS NOT NULL THEN 1 ELSE 0 END) AS has_raw,
  max(CASE WHEN row_count > 0 AND acknowledged_at IS NOT NULL THEN 1 ELSE 0 END) AS has_parsed,
  max(CASE WHEN source_capture_id IS NOT NULL AND captured_at >= {WEEK} THEN 1 ELSE 0 END) AS recent_raw,
  max(CASE WHEN source_capture_id IS NOT NULL AND captured_at < {WEEK} THEN 1 ELSE 0 END) AS older_raw
FROM (
  SELECT regexp_extract(scope_values_json, '"competition_id","([^"]+)"', 1) AS competition_id,
         regexp_extract(scope_values_json, '"edition_id","([^"]+)"', 1) AS edition_id,
         source_capture_id, row_count, acknowledged_at, captured_at
  FROM iceberg.ops.transfermarkt_core_pages_v1
) pages
WHERE competition_id IS NOT NULL AND edition_id IS NOT NULL
GROUP BY 1, 2
""".strip()
TM_PAGES_COLUMNS = ("competition_id", "edition_id", "has_raw", "has_parsed", "recent_raw", "older_raw")

SOFASCORE_SEASONS_SQL = (
    "SELECT DISTINCT CAST(CAST(season_id AS bigint) AS varchar) AS season_id "
    "FROM iceberg.bronze.sofascore_schedule "
    "WHERE season_id IS NOT NULL"
)


@dataclass(frozen=True)
class SecondarySource:
    name: str
    table: str
    scope_label: str
    scope_expr: str
    identity: str | None = None
    fallback: tuple[str, str, str] | None = None


SECONDARY_SOURCES = (
    SecondarySource("FBref", "fbref_schedule", "лига×сезон", "league || '|' || CAST(season AS varchar)"),
    SecondarySource("ESPN", "espn_schedule", "лига×сезон", "league || '|' || CAST(season AS varchar)"),
    SecondarySource("Understat", "understat_schedule", "лига×сезон", "league || '|' || CAST(season AS varchar)"),
    SecondarySource("ClubElo", "clubelo_rank_snapshot", "дат рейтинга", "CAST(rating_date AS varchar)",
                    identity="src_clubelo"),
    SecondarySource(
        "SoFIFA",
        "sofifa_player",
        "ростеров FIFA",
        "CAST(roster_id AS varchar)",
        fallback=(
            "sofifa_player_ratings",
            "изданий FIFA (legacy)",
            "CAST(fifa_edition AS varchar)",
        ),
    ),
    SecondarySource("MatchHistory", "matchhistory_results", "лига×сезон", "league || '|' || CAST(season AS varchar)"),
)
SECONDARY_COLUMNS = ("rows", "scopes", "last_ingested_at")


def secondary_sql(source: SecondarySource) -> str:
    return (f"SELECT count(*) AS rows, count(DISTINCT {source.scope_expr}) AS scopes, "
            f"CAST(max(_ingested_at) AS varchar) AS last_ingested_at "
            f"FROM iceberg.bronze.{source.table}")


def all_sql() -> list[str]:
    statements = [source.sql for source in MAIN_SOURCES]
    statements += [TM_PAGES_SQL, _proxy_runs("transfermarkt"), SOFASCORE_SEASONS_SQL]
    statements += [secondary_sql(source) for source in SECONDARY_SOURCES]
    return statements


# --------------------------------------------------------------------------- host I/O

def mark_query(query: str, columns: tuple[str, ...]) -> str:
    """Tag rows so an empty result stays distinguishable from a wrapper failure."""
    fields = ",".join(f"CAST(q.{column} AS varchar)" for column in columns)
    ends = ",".join(f"'{MARK_END}'" for _ in columns)
    return f"SELECT '{MARK_DATA}', {fields} FROM ({query}) q UNION ALL SELECT '{MARK_END}', {ends}"


def parse_marked_csv(stdout: str, columns: tuple[str, ...]) -> list[dict[str, str | None]]:
    rows = list(csv.reader(io.StringIO(stdout), strict=True))
    ends = [row for row in rows if row and row[0] == MARK_END]
    if ends != [[MARK_END] * (len(columns) + 1)]:
        raise ValueError("missing or malformed Trino result marker")
    output = []
    for row in rows:
        if not row or row[0] == MARK_END:
            continue
        if row[0] != MARK_DATA or len(row) != len(columns) + 1:
            raise ValueError("malformed Trino result row")
        output.append({key: None if value in ("", "NULL") else value
                       for key, value in zip(columns, row[1:])})
    return output


def host_trino(query: str, columns: tuple[str, ...], *, identity: str | None = None) -> list[dict[str, str | None]]:
    cmd = [TRINO_RO]
    if identity is not None:
        cmd.extend(["--identity", identity])
    cmd.append(mark_query(query, columns))
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=True)
    return parse_marked_csv(result.stdout, columns)


def _run_trino(run, query: str, columns: tuple[str, ...], *, identity: str | None = None) -> list[dict[str, str | None]]:
    """Invoke ``run`` with ``identity`` when it accepts that keyword argument."""
    params = inspect.signature(run).parameters
    accepts_identity = "identity" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    if accepts_identity:
        return run(query, columns, identity=identity)
    return run(query, columns)


# --------------------------------------------------------------------------- pure logic

def _int(value) -> int | None:
    return None if value is None else int(float(value))


def transfermarkt_targets(path: Path | None = None) -> set[tuple[str, str]]:
    from scrapers.transfermarkt.denominator import load_denominator

    denominator = load_denominator(path)
    targets = set()
    for competition_id in denominator.denominator_ids():
        row = denominator.row(competition_id)
        for saison in (row.current_saison_id, *row.step2_saison_ids):
            targets.add((competition_id, str(saison)))
    return targets


def transfermarkt_counts(targets: set[tuple[str, str]], rows: list[dict]) -> dict[str, int]:
    by_key = {(row["competition_id"], row["edition_id"]): row for row in rows}
    hit = [by_key[key] for key in targets if key in by_key]
    return {
        "denominator": len(targets),
        "raw": sum(_int(row["has_raw"]) == 1 for row in hit),
        "parsed": sum(_int(row["has_parsed"]) == 1 for row in hit),
        "new_raw_7d": sum(_int(row["recent_raw"]) == 1 and _int(row["older_raw"]) != 1 for row in hit),
    }


def sofascore_snapshot_seasons(path: Path) -> set[str]:
    data = json.loads(path.read_text())
    tournaments = data.get("tournaments", data) if isinstance(data, dict) else data
    if isinstance(tournaments, dict):
        tournaments = list(tournaments.values())
    return {str(season["source_season_id"])
            for tournament in tournaments for season in tournament.get("seasons", [])}


def pct(part: int | None, whole: int | None) -> str:
    if part is None or not whole:
        return "—"
    return f"{100.0 * part / whole:.1f}%"


def fmt_int(value: int | None) -> str:
    return "—" if value is None else f"{value:,}".replace(",", " ")


def fmt_bytes(value: int | None) -> str:
    if value is None:
        return "нет данных"
    gib = value / 2**30
    return f"{gib:.2f} GiB (≈${gib * USD_PER_GIB:.0f})"


def render_markdown(snapshot: dict) -> str:
    lines = [
        f"# Покрытие Bronze — {snapshot['generated_at']}",
        "",
        f"Git SHA: `{snapshot.get('git_sha') or 'unknown'}`. Только чтение; определения — в "
        "`scripts/coverage_report.py`.",
        "",
        "## Главные источники",
        "",
        "| Источник | Единица | Цель | Сырьё | % | Распарсено | % | Новое сырьё за 7 дн | Прокси за 7 дн |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, item in snapshot["main"].items():
        if "error" in item:
            lines.append(f"| {name} | {item.get('unit', '')} | ошибка: {item['error']} | | | | | | |")
            continue
        if "skipped" in item:
            lines.append(f"| {name} | {item.get('unit', '')} | {item['skipped']} | | | | | | |")
            continue
        d, r, p = item["denominator"], item["raw"], item["parsed"]
        lines.append(
            f"| {name} | {item['unit']} | {fmt_int(d)} | {fmt_int(r)} | {pct(r, d)} | "
            f"{fmt_int(p)} | {pct(p, d)} | {fmt_int(item['new_raw_7d'])} | {fmt_bytes(item['proxy_bytes_7d'])} |")
    seasons = snapshot.get("sofascore_seasons")
    if seasons:
        lines += ["", f"SofaScore, сезоны снимка all-men с расписанием в Bronze: "
                      f"{fmt_int(seasons['with_schedule'])} из {fmt_int(seasons['snapshot'])} "
                      f"({pct(seasons['with_schedule'], seasons['snapshot'])})."]
    lines += [
        "",
        "## Второстепенные источники",
        "",
        "| Источник | Таблица | Строк | Срезов | Последняя загрузка |",
        "|---|---|---:|---:|---|",
    ]
    for name, item in snapshot["secondary"].items():
        if "error" in item:
            lines.append(f"| {name} | `{item.get('table', '')}` | ошибка: {item['error']} | | |")
            continue
        lines.append(f"| {name} | `{item['table']}` | {fmt_int(item['rows'])} | "
                     f"{fmt_int(item['scopes'])} {item['scope_label']} | {item['last_ingested_at'] or '—'} |")
    lines += ["", "Прокси оценивается по $%.0f/GiB, как на странице статуса." % USD_PER_GIB, ""]
    return "\n".join(lines)


# --------------------------------------------------------------------------- collection

def _error(exc: Exception) -> str:
    text = getattr(exc, "stderr", None) or str(exc)
    return " ".join(str(text).split())[:160]


def _is_missing_table_error(exc: Exception) -> bool:
    text = _error(exc).lower()
    return (
        "table_not_found" in text
        or "does not exist" in text
        or "no such table" in text
    )


def collect_snapshot(run=host_trino, tm_targets=None, sofascore_snapshot: Path | None = SOFASCORE_SNAPSHOT,
                     git_sha: str | None = None, now: datetime | None = None,
                     include_fotmob: bool = False) -> dict:
    now = now or datetime.now(timezone.utc)
    snapshot = {"generated_at": now.strftime("%Y-%m-%d %H:%M UTC"), "git_sha": git_sha,
                "main": {}, "secondary": {}}
    for source in MAIN_SOURCES:
        if source.name in N5_METERED_SOURCES and not include_fotmob:
            snapshot["main"][source.name] = {"unit": source.unit, "skipped": N5_SKIP_NOTE}
            continue
        try:
            row = _run_trino(run, source.sql, MAIN_COLUMNS, identity=source.identity)[0]
            snapshot["main"][source.name] = {"unit": source.unit, **{k: _int(row[k]) for k in MAIN_COLUMNS}}
        except Exception as exc:  # noqa: BLE001 - one source must not hide the rest
            snapshot["main"][source.name] = {"unit": source.unit, "error": _error(exc)}
        if source.name == "SofaScore" and sofascore_snapshot and sofascore_snapshot.exists():
            try:
                expected = sofascore_snapshot_seasons(sofascore_snapshot)
                seen = {
                    row["season_id"]
                    for row in _run_trino(run, SOFASCORE_SEASONS_SQL, ("season_id",), identity=source.identity)
                }
                snapshot["sofascore_seasons"] = {"snapshot": len(expected),
                                                 "with_schedule": len(expected & seen)}
            except Exception as exc:  # noqa: BLE001
                snapshot["sofascore_seasons_error"] = _error(exc)
    try:
        targets = tm_targets if tm_targets is not None else transfermarkt_targets()
        counts = transfermarkt_counts(targets, _run_trino(run, TM_PAGES_SQL, TM_PAGES_COLUMNS))
        proxy = _run_trino(run, _proxy_runs("transfermarkt"), ("proxy",))[0]["proxy"]
        snapshot["main"]["Transfermarkt"] = {"unit": TM_UNIT, **counts, "proxy_bytes_7d": _int(proxy)}
    except Exception as exc:  # noqa: BLE001
        snapshot["main"]["Transfermarkt"] = {"unit": TM_UNIT, "error": _error(exc)}
    for source in SECONDARY_SOURCES:
        base = {"table": f"bronze.{source.table}", "scope_label": source.scope_label}
        try:
            row = _run_trino(run, secondary_sql(source), SECONDARY_COLUMNS, identity=source.identity)[0]
            snapshot["secondary"][source.name] = {**base, "rows": _int(row["rows"]),
                                                  "scopes": _int(row["scopes"]),
                                                  "last_ingested_at": row["last_ingested_at"]}
        except Exception as exc:  # noqa: BLE001
            if source.fallback is not None and _is_missing_table_error(exc):
                fb_table, fb_label, fb_expr = source.fallback
                fb_source = SecondarySource(
                    source.name, fb_table, fb_label, fb_expr, identity=source.identity
                )
                fb_base = {"table": f"bronze.{fb_table}", "scope_label": fb_label}
                try:
                    row = _run_trino(run, secondary_sql(fb_source), SECONDARY_COLUMNS, identity=fb_source.identity)[0]
                    snapshot["secondary"][source.name] = {**fb_base, "rows": _int(row["rows"]),
                                                          "scopes": _int(row["scopes"]),
                                                          "last_ingested_at": row["last_ingested_at"]}
                    continue
                except Exception as fb_exc:  # noqa: BLE001
                    snapshot["secondary"][source.name] = {**fb_base, "error": _error(fb_exc)}
                    continue
            snapshot["secondary"][source.name] = {**base, "error": _error(exc)}
    return snapshot


def _git_sha() -> str | None:
    try:
        return subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--short=9", "HEAD"],
                              capture_output=True, text=True, check=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--input", type=Path, help="render a saved JSON snapshot")
    mode.add_argument("--host-read-only", action="store_true", help="query Trino via trino-ro.sh")
    parser.add_argument("--snapshot-out", type=Path, help="write the collected snapshot JSON here")
    parser.add_argument("--output", type=Path, help="write markdown here instead of stdout")
    parser.add_argument("--print-sql", action="store_true", help="print the SELECT statements and exit")
    parser.add_argument("--include-fotmob", action="store_true",
                        help="also query FotMob tables (counts against FotMob load-meter norm N5)")
    args = parser.parse_args(argv)

    if args.print_sql:
        print("\n;\n".join(all_sql()))
        return 0
    if not (args.input or args.host_read_only):
        parser.error("one of --input, --host-read-only or --print-sql is required")
    if args.input:
        snapshot = json.loads(args.input.read_text())
    else:
        snapshot = collect_snapshot(git_sha=_git_sha(), include_fotmob=args.include_fotmob)
        if args.snapshot_out:
            args.snapshot_out.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n")
    markdown = render_markdown(snapshot)
    if args.output:
        args.output.write_text(markdown)
    else:
        print(markdown)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
