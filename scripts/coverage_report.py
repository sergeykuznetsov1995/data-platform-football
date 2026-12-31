#!/usr/bin/env python3
"""Bronze coverage report (#2673): one table of collected history per source.

Read-only. ``--host-read-only`` runs SELECT queries through the host wrapper
``/root/.claude/bin/trino-ro.sh`` and saves a JSON snapshot; ``--input`` renders
a saved snapshot offline. A failing source is reported as an error row and does
not stop the other sources.

Definitions (main sources):
  target   - units the source should eventually have (finished matches or,
             for Transfermarkt, players of the squad-membership universe that
             the daily refresh scans);
  raw      - target units with at least one saved raw response;
  parsed   - target units published to typed Bronze;
  new 7d   - target units whose first raw response was saved in the last 7 days;
  proxy 7d - paid proxy bytes in the last 7 days.

FotMob is read as ``src_fotmob``: the FotMob Trino load meter counts any SELECT
on FotMob tables by the ``airflow`` principal as a blocking operation of norm N5
(docs/operations/fotmob-load-meter.md), while its own principal is not blocking.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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

def _resolve_sofascore_snapshot() -> Path:
    preferred = Path("/var/lib/dpf/sofascore/all-men/snapshot.json")
    try:
        if preferred.is_file():
            return preferred
    except OSError:
        pass
    return Path("/root/sofascore-runtime/all-men/snapshot.json")


TRINO_RO = "/root/.claude/bin/trino-ro.sh"
SOFASCORE_SNAPSHOT = _resolve_sofascore_snapshot()
USD_PER_GIB = 4.0  # same estimate as /root/watchdog/status_page.py
MARK_DATA = "coverage_data"
MARK_END = "coverage_end"
WEEK = "current_timestamp - INTERVAL '7' DAY"
# ISO-8601 UTC text, for manifests that store fetched_at as varchar.
WEEK_ISO = "to_iso8601(current_timestamp AT TIME ZONE 'UTC' - INTERVAL '7' DAY)"
MAIN_COLUMNS = ("denominator", "raw", "parsed", "new_raw_7d", "proxy_bytes_7d")
COLLECT_WORKERS = 4  # parallel trino-ro.sh queries


def _main_sql(target: str, raw: str, parsed: str, proxy: str, week: str = WEEK,
              extra: tuple[tuple[str, str], ...] = ()) -> str:
    """Counts of target units; ``raw`` yields (id, first_at), ``parsed`` yields id.

    Trino inlines CTEs, so every input is referenced exactly once: the three id
    sets are stacked with presence flags and grouped by id. A NULL id never
    matches a target id (as with ``IN``), but still counts once in the target.
    ``extra`` adds scalar ``(name, sql)`` columns after the main ones.
    """
    extra_sql = "".join(f",\n  ({sql}) AS {name}" for name, sql in extra)
    return f"""
WITH u AS (
  SELECT id, 0 AS in_d, 1 AS in_r, 0 AS in_p, first_at FROM ({raw}) r
  UNION ALL SELECT id, 1, 0, 0, NULL FROM ({target}) d
  UNION ALL SELECT id, 0, 0, 1, NULL FROM ({parsed}) p
),
g AS (
  SELECT id, max(in_d) AS in_d, max(in_r) AS in_r, max(in_p) AS in_p, max(first_at) AS first_at
  FROM u GROUP BY id
)
SELECT
  count_if(in_d = 1) AS denominator,
  count_if(in_d = 1 AND in_r = 1 AND id IS NOT NULL) AS raw,
  count_if(in_d = 1 AND in_p = 1 AND id IS NOT NULL) AS parsed,
  count_if(in_d = 1 AND in_r = 1 AND id IS NOT NULL AND first_at >= {week}) AS new_raw_7d,
  ({proxy}) AS proxy_bytes_7d{extra_sql}
FROM g
""".strip()


def _proxy_runs(source: str) -> str:
    return ("SELECT sum(provider_metered_bytes) AS proxy FROM iceberg.ops.proxy_traffic_runs "
            f"WHERE source = '{source}' AND run_date >= current_date - INTERVAL '7' DAY")


def _whoscored_class_a_sql() -> str:
    """Class-A tournaments: the only ones whose match pages carry Opta events."""
    from scrapers.whoscored.catalog import CLASS_A_TOURNAMENT_IDS

    return ", ".join(str(tid) for tid in sorted(CLASS_A_TOURNAMENT_IDS))


# Seasons with any schedule row, as one comma-separated cell of the SofaScore row.
SOFASCORE_SEASONS_SQL = (
    "SELECT array_join(array_agg(DISTINCT CAST(CAST(season_id AS bigint) AS varchar)), ',') "
    "FROM iceberg.bronze.sofascore_schedule "
    "WHERE season_id IS NOT NULL"
)


@dataclass(frozen=True)
class MainSource:
    name: str
    unit: str
    sql: str
    identity: str | None = None
    extra_columns: tuple[str, ...] = ()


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
            extra=(("season_ids", SOFASCORE_SEASONS_SQL),),
        ),
        identity="src_sofascore",
        extra_columns=("season_ids",),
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
        identity="src_fotmob",
    ),
    MainSource(
        "WhoScored", "завершённый матч турнира класса A",
        _main_sql(
            "SELECT DISTINCT CAST(game_id AS varchar) AS id FROM iceberg.bronze.whoscored_schedule "
            f"WHERE CAST(status AS varchar) = '6' AND tournament_id IN ({_whoscored_class_a_sql()})",
            "SELECT CAST(game_id AS varchar) AS id, min(fetched_at) AS first_at "
            "FROM iceberg.bronze.whoscored_match_ingest_manifest WHERE raw_uri IS NOT NULL GROUP BY 1",
            # The 'success' manifest row is appended after the match datasets are
            # published. On 2026-12-29 it matched DISTINCT game_id of
            # whoscored_events (112 M rows) exactly within the target: 60 637 each.
            "SELECT DISTINCT CAST(game_id AS varchar) AS id FROM iceberg.bronze.whoscored_match_ingest_manifest "
            "WHERE state = 'success'",
            "SELECT sum(paid_bytes) FROM iceberg.bronze.whoscored_match_ingest_manifest "
            f"WHERE fetched_at >= {WEEK}",
        ),
    ),
    # Unit = player of the daily-refresh universe (scrapers/transfermarkt/daily_refresh.py
    # load_player_universe). A player counts once his career (transfer history or
    # market-value history) is in Bronze; those rows are replayed from raw captures.
    MainSource(
        "Transfermarkt", "игрок (история карьеры)",
        _main_sql(
            "SELECT DISTINCT player_id AS id FROM iceberg.bronze.transfermarkt_squad_memberships "
            "WHERE player_id IS NOT NULL",
            "SELECT id, min(first_at) AS first_at FROM ("
            "SELECT player_id AS id, captured_at AS first_at FROM iceberg.bronze.transfermarkt_transfer_events "
            "WHERE source_capture_id IS NOT NULL "
            "UNION ALL SELECT player_id AS id, captured_at AS first_at "
            "FROM iceberg.bronze.transfermarkt_market_value_points WHERE source_capture_id IS NOT NULL"
            ") careers GROUP BY id",
            "SELECT player_id AS id FROM iceberg.bronze.transfermarkt_transfer_events "
            "UNION SELECT player_id AS id FROM iceberg.bronze.transfermarkt_market_value_points",
            _proxy_runs("transfermarkt"),
        ),
    ),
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
    # Live ESPN Bronze (espn-live contour) publishes matches to espn_match;
    # espn_schedule is the frozen legacy table (last load 2026-08-01).
    SecondarySource("ESPN", "espn_match", "лига×сезон",
                    "competition_slug || '|' || CAST(season_year AS varchar)"),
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


def _collect_main(run, source: MainSource) -> tuple[dict, dict | None]:
    """Return the snapshot item and the raw row (``None`` on error)."""
    try:
        row = _run_trino(run, source.sql, MAIN_COLUMNS + source.extra_columns, identity=source.identity)[0]
    except Exception as exc:  # noqa: BLE001 - one source must not hide the rest
        return {"unit": source.unit, "error": _error(exc)}, None
    return {"unit": source.unit, **{k: _int(row[k]) for k in MAIN_COLUMNS}}, row


def _secondary_item(run, source: SecondarySource) -> dict:
    row = _run_trino(run, secondary_sql(source), SECONDARY_COLUMNS, identity=source.identity)[0]
    return {"table": f"bronze.{source.table}", "scope_label": source.scope_label,
            "rows": _int(row["rows"]), "scopes": _int(row["scopes"]),
            "last_ingested_at": row["last_ingested_at"]}


def _collect_secondary(run, source: SecondarySource) -> dict:
    try:
        return _secondary_item(run, source)
    except Exception as exc:  # noqa: BLE001
        if source.fallback is None or not _is_missing_table_error(exc):
            return {"table": f"bronze.{source.table}", "scope_label": source.scope_label,
                    "error": _error(exc)}
    fb_table, fb_label, fb_expr = source.fallback
    fb_source = SecondarySource(source.name, fb_table, fb_label, fb_expr, identity=source.identity)
    try:
        return _secondary_item(run, fb_source)
    except Exception as fb_exc:  # noqa: BLE001
        return {"table": f"bronze.{fb_table}", "scope_label": fb_label, "error": _error(fb_exc)}


def collect_snapshot(run=host_trino, sofascore_snapshot: Path | None = SOFASCORE_SNAPSHOT,
                     git_sha: str | None = None, now: datetime | None = None,
                     workers: int = COLLECT_WORKERS) -> dict:
    now = now or datetime.now(timezone.utc)
    snapshot = {"generated_at": now.strftime("%Y-%m-%d %H:%M UTC"), "git_sha": git_sha,
                "main": {}, "secondary": {}}
    # Each query is one trino-ro.sh subprocess; run sources side by side and
    # keep the report order fixed. The slowest (SofaScore) is submitted first.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        main = [(source, pool.submit(_collect_main, run, source)) for source in MAIN_SOURCES]
        secondary = [(source, pool.submit(_collect_secondary, run, source)) for source in SECONDARY_SOURCES]
        for source, future in main:
            item, row = future.result()
            snapshot["main"][source.name] = item
            if source.name == "SofaScore" and sofascore_snapshot and sofascore_snapshot.exists():
                if row is None:
                    snapshot["sofascore_seasons_error"] = item["error"]
                    continue
                try:
                    expected = sofascore_snapshot_seasons(sofascore_snapshot)
                    seen = set(filter(None, (row.get("season_ids") or "").split(",")))
                    snapshot["sofascore_seasons"] = {"snapshot": len(expected),
                                                     "with_schedule": len(expected & seen)}
                except Exception as exc:  # noqa: BLE001
                    snapshot["sofascore_seasons_error"] = _error(exc)
        for source, future in secondary:
            snapshot["secondary"][source.name] = future.result()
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
    args = parser.parse_args(argv)

    if args.print_sql:
        print("\n;\n".join(all_sql()))
        return 0
    if not (args.input or args.host_read_only):
        parser.error("one of --input, --host-read-only or --print-sql is required")
    if args.input:
        snapshot = json.loads(args.input.read_text())
    else:
        snapshot = collect_snapshot(git_sha=_git_sha())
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
