"""ClubElo daily snapshot from ``/Ranking`` + ``/Results`` (#1463).

One run, in this order:

1. ``/Ranking`` → raw row (``bronze.clubelo_raw_page``) first, then the parse
   and the fail-closed contract (``parse_ranking`` + ``check_ranking``, C1–C6).
2. ``/Results`` → raw row, parse. Its h1 date may be newer than the /Ranking
   h1 date (owner decision 25.09 on M-09: the site rebuilds /Ranking later,
   live 25.09 /Ranking 2026-09-22 vs /Results 2026-09-24) — both are written,
   each under its own date. Only an OLDER /Results is fetched again after
   ``results_retry_pause`` (10 min), up to ``results_retries`` (3) times;
   still older → nothing parsed is written. Skipped (``results_skipped``)
   when the /Ranking date is already stored in the snapshot AND in
   ``clubelo_result`` (#1465: the run is every 4 h, the date lives ~10–57 h);
   the ~3-day /Results window of the next date updates ``is_final``.
3. Completeness guard of the snapshot (``check_completeness``): absolute
   (>= 85 % of 1741 clubs), against the previous rating date (>= 85 %) and,
   only when this rating date is already stored, ``min_replace_ratio`` 0.9
   (M-06). A new partition is therefore still guarded.
4. ``bronze.clubelo_rank_snapshot``: the ``rating_date`` partition is replaced
   in one Iceberg transaction — never APPEND (#314). The same rating date again
   (the site did not rebuild yet) is a plain replace, no alert.
5. ``bronze.clubelo_result``: MERGE by ``(match_date, home_key, away_key)``.
   The /Results window is ~3 days and partial, so a replace by match date
   would erase rows of an earlier fetch (R-34, R-58); a new fetch updates the
   score and ``is_final``.
6. On a NEW rating date only: up to 10 club pages whose slug is linked from
   today's /Ranking but absent from the history manifest go through the
   history run (``history.collect_new_slugs``). Its failure makes the run red
   but does not roll back the written snapshot.
7. Together with a /Results fetch, and on every re-run of the same rating
   date while ``clubelo_fixture`` holds no rows of it (01.11: the site served
   the page without its match table — one fetch per date lost the day):
   ``/Fixtures`` → raw row, parse (``parse_fixtures``),
   ``bronze.clubelo_fixture``: the partition of the page's h1 date is replaced (one row per match, the
   site's forecast as of that fetch; #1982). Best effort: a failure lands in
   ``fixtures_error`` and never reddens the run or touches the other tables;
   a layout change writes no parsed fixture rows.

Any failed contract check, guard, date mismatch, block or error before step 4
writes nothing parsed, logs the failed check and exits non-zero. No Telegram
from here (#1465): with a run every 4 h it would repeat on every red run; the
alert with dedup is the host watchdog ``clubelo_stall_watch.py``.
"""

from __future__ import annotations

import logging
import math
import time
import uuid
from collections import Counter
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

import pyarrow as pa

from scrapers.base.pyiceberg_writer import DEFAULT_COMPARE_IGNORE_COLUMNS, WriteSpec
from scrapers.clubelo import history
from scrapers.clubelo.parse import (
    FixturesPage,
    LayoutChanged,
    RankingPage,
    ResultsPage,
    check_ranking,
    parse_fixtures,
    parse_ranking,
    parse_results,
)
from scrapers.clubelo.transport import (
    ClubEloBlocked,
    ClubEloFetchError,
    ClubEloTransport,
    Page,
    get_source,
    safe_gunzip,
)

logger = logging.getLogger(__name__)

DATABASE = history.DATABASE
SNAPSHOT_TABLE = "clubelo_rank_snapshot"
SNAPSHOT_KEYS = ("rating_date", "club_key")
RESULT_TABLE = "clubelo_result"
RESULT_KEYS = ("match_date", "home_key", "away_key")
FIXTURE_TABLE = "clubelo_fixture"
FIXTURE_KEYS = ("rating_date", "game_id")
EXPECTED_CLUBS = 1741  # eloData rows of /Ranking on 2026-09-22
# Seasonal off-season pruning on ClubElo dropped /Ranking from 1,813 (2026-12-20)
# to 1,733 (2026-12-21..25) and 1,581 (2026-12-27: -8.7% DoD, -9.2% vs baseline,
# 100.0% accordion integrity). 0.85 accommodates year-end inactive-club pruning
# while parse.RANKING_MIN_ROWS (1500) and G3 MIN_REPLACE_RATIO (0.90) stay intact.
MIN_COMPLETENESS = 0.85
MIN_REPLACE_RATIO = 0.9
SNAPSHOT_LOOKBACK_DAYS = 14
_REPLACE_COMPARE_IGNORE_COLUMNS = (*DEFAULT_COMPARE_IGNORE_COLUMNS, "fetched_at")
RESULTS_RETRIES = 3
RESULTS_RETRY_PAUSE = 600.0

_META = [
    ("model_version", pa.string()),
    ("_source", pa.string()),
    ("_ingested_at", pa.timestamp("us")),
    ("_batch_id", pa.string()),
]

SNAPSHOT_SCHEMA = pa.schema(
    [
        ("rating_date", pa.date32()),  # h1 date of /Ranking; the partition
        ("page_created_at", pa.timestamp("us")),  # "Page created on …", naive UTC
        ("fetched_at", pa.timestamp("us")),
        ("club_key", pa.string()),  # slug as is (case kept) or "~CC:Name"
        ("slug", pa.string()),
        ("name", pa.string()),
        ("country", pa.string()),
        ("level", pa.int32()),
        ("level_group", pa.string()),
        ("level_section", pa.string()),
        ("rank", pa.int32()),
        ("elo", pa.int32()),
        ("elo_precise", pa.float64()),
        ("golo", pa.float64()),
        ("elo_delta_1d_raw", pa.string()),
        ("is_provisional", pa.bool_()),
    ]
    + _META
)

RESULT_SCHEMA = pa.schema(
    [
        ("match_date", pa.date32()),  # the partition
        ("home_key", pa.string()),
        ("away_key", pa.string()),
        ("row_seq", pa.int32()),
        ("home_slug", pa.string()),
        ("home_tlc", pa.string()),
        ("home_name", pa.string()),
        ("home_country", pa.string()),
        ("home_rank", pa.int32()),
        ("away_slug", pa.string()),
        ("away_tlc", pa.string()),
        ("away_name", pa.string()),
        ("away_country", pa.string()),
        ("away_rank", pa.int32()),
        ("prior_delta", pa.float64()),
        ("prior_delta_sigma", pa.float64()),
        ("prior_delta_raw", pa.string()),  # cell text: "-100.0 ±80" or "NEW"
        ("hfa", pa.float64()),
        ("elo_pct", pa.float64()),
        ("ft", pa.string()),
        ("et", pa.string()),
        ("pen", pa.string()),
        ("game_delta", pa.float64()),
        ("game_delta_sigma", pa.float64()),
        ("post_game_delta", pa.float64()),
        ("post_game_delta_sigma", pa.float64()),
        ("is_final", pa.bool_()),
        ("rating_date", pa.date32()),  # h1 date of the /Results page
        ("page_created_at", pa.timestamp("us")),
        ("fetched_at", pa.timestamp("us")),
    ]
    + _META
)


_FIXTURE_SIDE = [
    ("key", pa.string()),
    ("slug", pa.string()),
    ("tlc", pa.string()),
    ("name", pa.string()),
    ("country", pa.string()),
    ("rank", pa.int32()),
    ("so_far", pa.float64()),  # "So Far" in ``so_far_unit`` (Points on 30.10)
    ("win_pct", pa.float64()),  # "1" for home, "2" for away
    ("stake", pa.string()),  # "At stake": Champion, Relegation, Round of 16, …
    # Stake percents as shown: "2.2", a bound "<0.1", impossible "0"
    ("stake_chance", pa.string()),
    ("stake_if_win", pa.string()),
    ("stake_if_draw", pa.string()),
    ("stake_if_loss", pa.string()),
]

FIXTURE_SCHEMA = pa.schema(
    [
        ("rating_date", pa.date32()),  # h1 date of /Fixtures; the partition
        ("game_id", pa.int64()),  # the site's game id (data-live-status-game-id)
        ("kickoff_utc", pa.timestamp("us")),
        ("competition", pa.string()),  # section row: league/stage as shown
        ("so_far_unit", pa.string()),
        ("row_seq", pa.int32()),
        ("draw_pct", pa.float64()),
    ]
    + [(f"home_{name}", kind) for name, kind in _FIXTURE_SIDE]
    + [(f"away_{name}", kind) for name, kind in _FIXTURE_SIDE]
    + [
        ("page_created_at", pa.timestamp("us")),
        ("fetched_at", pa.timestamp("us")),
    ]
    + _META
)


class GuardRefused(RuntimeError):
    """The snapshot is too small to replace a partition — nothing written."""


class DatesDiffer(RuntimeError):
    """/Results kept an h1 date older than /Ranking after every retry."""


def _coerce_date(value: Any, *, field_name: str) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, str):
        text = value.strip()
        if len(text) == 10:
            return date.fromisoformat(text)
    raise ValueError(f"{field_name} must be a date or YYYY-MM-DD string, got {value!r}")


def _count_snapshot_table(
    table: pa.Table, rating_date: date
) -> Tuple[Optional[int], Optional[int]]:
    if table.num_rows == 0:
        return None, None
    counts: Counter[date] = Counter()
    for raw_day, is_prov in zip(
        table["rating_date"].to_pylist(), table["is_provisional"].to_pylist()
    ):
        if raw_day is None or is_prov is not False:
            continue
        day = _coerce_date(raw_day, field_name="rating_date")
        if day <= rating_date:
            counts[day] += 1
    same = previous = None
    for day in sorted(counts, reverse=True)[:2]:
        if day == rating_date:
            same = counts[day]
        elif previous is None:
            previous = counts[day]
    return same, previous


class IcebergDailyStore:
    """Zero-Trino writer of daily ClubElo tables (replace_scope / upsert_scope)."""

    def __init__(self, writer=None, database: str = DATABASE) -> None:
        self._owns_writer = writer is None
        if writer is None:
            from scrapers.clubelo.iceberg_writer import ClubEloIcebergWriter

            writer = ClubEloIcebergWriter()
        self.writer = writer
        self.database = database

    def close(self) -> None:
        if not self._owns_writer:
            return
        closer = getattr(self.writer, "close", None)
        if callable(closer):
            closer()

    def ensure_tables(self) -> None:
        self.writer.ensure_table(
            self.database, SNAPSHOT_TABLE, SNAPSHOT_SCHEMA,
            partition_columns=("rating_date",),
        )
        self.writer.ensure_table(
            self.database, RESULT_TABLE, RESULT_SCHEMA,
            partition_columns=("match_date",),
        )
        self.writer.ensure_table(
            self.database, FIXTURE_TABLE, FIXTURE_SCHEMA,
            partition_columns=("rating_date",),
        )

    def _scan_snapshot_window(self, rating_date: date) -> Optional[pa.Table]:
        if not hasattr(self.writer, "load_table"):
            return None
        target = self.writer.load_table(self.database, SNAPSHOT_TABLE)
        scanner = getattr(target, "scan", None)
        if not callable(scanner):
            return None
        from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

        min_date = (rating_date - timedelta(days=SNAPSHOT_LOOKBACK_DAYS)).isoformat()
        max_date = rating_date.isoformat()
        table = scanner(
            row_filter=And(
                GreaterThanOrEqual("rating_date", min_date),
                LessThanOrEqual("rating_date", max_date),
            ),
            selected_fields=("rating_date", "is_provisional"),
        ).to_arrow()
        return table if isinstance(table, pa.Table) else None

    def snapshot_counts(self, rating_date: date) -> Tuple[Optional[int], Optional[int]]:
        """eloData rows ``(of this rating date, of the latest earlier date)``."""

        window = self._scan_snapshot_window(rating_date)
        if window is not None:
            same, previous = _count_snapshot_table(window, rating_date)
            if previous is not None:
                return same, previous

        table = self.writer.scan_keys(
            self.database, SNAPSHOT_TABLE, ("rating_date", "is_provisional")
        )
        return _count_snapshot_table(table, rating_date)

    def results_present(self, rating_date: date) -> bool:
        """Whether ``clubelo_result`` already holds rows of this /Results date."""

        table = self.writer.scan_keys(
            self.database,
            RESULT_TABLE,
            ("rating_date",),
            scope_filter={"rating_date": rating_date},
        )
        return table.num_rows > 0

    def fixtures_present(self, rating_date: date) -> bool:
        """Whether ``clubelo_fixture`` already holds rows of this rating date."""

        table = self.writer.scan_keys(
            self.database,
            FIXTURE_TABLE,
            ("rating_date",),
            scope_filter={"rating_date": rating_date},
        )
        return table.num_rows > 0

    def replace_snapshot(self, rating_date: date, rows: List[Dict[str, Any]]) -> int:
        return self._replace_by_rating_date(SNAPSHOT_TABLE, SNAPSHOT_KEYS, rating_date, rows)

    def replace_fixtures(self, rating_date: date, rows: List[Dict[str, Any]]) -> int:
        return self._replace_by_rating_date(FIXTURE_TABLE, FIXTURE_KEYS, rating_date, rows)

    def _replace_by_rating_date(
        self,
        name: str,
        natural_key: Tuple[str, ...],
        rating_date: date,
        rows: List[Dict[str, Any]],
    ) -> int:
        from scrapers.clubelo.iceberg_writer import SNAPSHOT_SOURCE

        spec = WriteSpec(
            database=self.database,
            table=name,
            mode="replace_scope",
            natural_key=natural_key,
            scope_filter={"rating_date": rating_date},
            source=SNAPSHOT_SOURCE,
            batch_id=history._batch_id_from_rows(rows),
            min_replace_ratio=MIN_REPLACE_RATIO,
            compare_ignore_columns=_REPLACE_COMPARE_IGNORE_COLUMNS,
        )
        result = self.writer.commit_batch(rows, spec)
        return result.rows_deduped

    def merge_results(self, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        from scrapers.clubelo.iceberg_writer import SNAPSHOT_SOURCE

        grouped: Dict[date, List[Dict[str, Any]]] = {}
        for row in rows:
            match_date = _coerce_date(row.get("match_date"), field_name="match_date")
            grouped.setdefault(match_date, []).append(row)
        scopes = [({"match_date": match_date}, grouped[match_date]) for match_date in sorted(grouped)]
        self.writer.commit_upsert_scopes(
            scopes,
            database=self.database,
            table=RESULT_TABLE,
            natural_key=RESULT_KEYS,
            source=SNAPSHOT_SOURCE,
            batch_id=history._batch_id_from_rows(rows),
            compare_ignore_columns=_REPLACE_COMPARE_IGNORE_COLUMNS,
        )


def check_completeness(
    elo_rows: int,
    same: Optional[int],
    previous: Optional[int],
    *,
    expected: int = EXPECTED_CLUBS,
) -> None:
    """Guard of the snapshot replace; raises ``GuardRefused``."""

    if elo_rows < MIN_COMPLETENESS * expected:
        raise GuardRefused(
            f"G1 {elo_rows} clubs < {MIN_COMPLETENESS:.0%} of {expected}"
        )
    if previous is not None and elo_rows < MIN_COMPLETENESS * previous:
        raise GuardRefused(
            f"G2 {elo_rows} clubs < {MIN_COMPLETENESS:.0%} of {previous} of the previous rating date"
        )
    if same is not None and elo_rows < MIN_REPLACE_RATIO * same:
        raise GuardRefused(
            f"G3 {elo_rows} clubs < {MIN_REPLACE_RATIO:.0%} of {same} already stored for this date"
        )


def _html(raw: Dict[str, Any]) -> str:
    return safe_gunzip(raw["body"]).decode("utf-8")


class _Daily:
    def __init__(self, transport: ClubEloTransport, store, history_store, batch_id: str,
                 result: Dict[str, Any]) -> None:
        self.transport = transport
        self.store = store
        self.history_store = history_store
        # One history run object: its raw-row builder (#1462) for both pages
        # and its club() for the new slugs.
        self.run = history._Run(transport, history_store, batch_id)
        self.meta = dict(self.run.meta)
        self.result = result

    def fetch(self, path: str) -> Tuple[Page, str]:
        page = self.transport.get(path)
        if page.status != 200:
            raise ClubEloFetchError(f"{path}: HTTP {page.status}")
        raw = self.run._raw_row(page)
        self.history_store.append(history.RAW_TABLE, [raw])  # raw-first
        return page, _html(raw)

    def ranking(self) -> Tuple[Page, RankingPage]:
        page, html = self.fetch("/Ranking")
        ranking = parse_ranking(html)
        check_ranking(ranking)
        return page, ranking

    def results(self, rating_date: date, retries: int, pause: float,
                sleep: Callable[[float], None]) -> Tuple[Page, ResultsPage]:
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise ValueError("results_retries must be an integer >= 0")
        for attempt in range(retries + 1):
            if attempt:
                sleep(pause)
            page, html = self.fetch("/Results")
            parsed = parse_results(html)
            self.result["results_attempts"] = attempt + 1
            if parsed.rating_date >= rating_date:
                return page, parsed
            logger.warning(
                "ClubElo /Results h1 date %s older than /Ranking %s (attempt %d of %d)",
                parsed.rating_date, rating_date, attempt + 1, retries + 1,
            )
        raise DatesDiffer(
            f"M-09 /Results h1 date {parsed.rating_date} older than /Ranking {rating_date} "
            f"after {retries + 1} attempts"
        )

    def fixtures(self, refetch_date: Optional[date] = None) -> None:
        """#1982: /Fixtures raw, parse, replace; a failure never reddens the run.

        ``refetch_date``: a re-run of this rating date — fetch only while no
        fixture rows of it are stored.
        """
        try:
            if refetch_date is not None and self.store.fixtures_present(refetch_date):
                return
            page, html = self.fetch("/Fixtures")
            self.result["fixtures_raw"] = True
            self.result["fixtures_wire_bytes"] = page.wire_bytes
            parsed: FixturesPage = parse_fixtures(html)
            self.result["fixtures_rating_date"] = parsed.rating_date.isoformat()
            if parsed.rows:
                common = {"rating_date": parsed.rating_date,
                          "page_created_at": parsed.page_created_at,
                          "fetched_at": page.fetched_at}
                self.store.replace_fixtures(
                    parsed.rating_date, [self.row(**common, **row) for row in parsed.rows])
            self.result["fixtures_rows"] = len(parsed.rows)
        except Exception as exc:
            self.result["fixtures_error"] = f"{type(exc).__name__}: {exc}"
            logger.warning("ClubElo /Fixtures failed: %s", self.result["fixtures_error"])

    def row(self, **values) -> Dict[str, Any]:
        return {**values, **self.meta, "_ingested_at": history._utcnow()}


def run_daily(
    transport: ClubEloTransport,
    store,
    history_store,
    *,
    source: str = "html",
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    results_retries: int = RESULTS_RETRIES,
    results_retry_pause: float = RESULTS_RETRY_PAUSE,
    new_slugs_limit: int = history.MAX_NEW_SLUGS,
    batch_id: Optional[str] = None,
) -> Dict[str, Any]:
    """One daily snapshot; see the module docstring. Returns the run report."""

    if isinstance(results_retries, bool) or not isinstance(results_retries, int) or results_retries < 0:
        raise ValueError("results_retries must be an integer >= 0")
    if (
        isinstance(results_retry_pause, bool)
        or not isinstance(results_retry_pause, (int, float))
        or not math.isfinite(results_retry_pause)
        or results_retry_pause < 0
    ):
        raise ValueError("results_retry_pause must be a finite number >= 0")
    if isinstance(new_slugs_limit, bool) or not isinstance(new_slugs_limit, int) or new_slugs_limit < 0:
        raise ValueError("new_slugs_limit must be an integer >= 0")
    get_source(source)
    started = clock()
    batch_id = batch_id or f"clubelo-daily-{history._utcnow():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    result: Dict[str, Any] = {
        "batch_id": batch_id,
        "rating_date": None,
        "page_created_at": None,
        "fetched_at": None,
        "rows": 0,  # eloData clubs written
        "provisional": 0,
        "snapshot_rows": 0,
        "levels_matched_pct": None,
        "elo_precise_matched": 0,
        "same_date": None,
        "results_rating_date": None,
        "results_skipped": False,
        "results_attempts": 0,
        "results_rows": 0,
        "results_final": 0,
        "results_duplicates": 0,
        "history_new_candidates": 0,
        "history_new_fetched": 0,
        "history_new_ok": 0,
        "history_new_no_page": 0,
        "history_new_failed": 0,
        "history_new_failed_slugs": [],
        "fixtures_raw": False,
        "fixtures_wire_bytes": 0,
        "fixtures_rating_date": None,
        "fixtures_rows": 0,
        "fixtures_error": None,
        "wire_bytes": 0,
        "wire_bytes_daily": 0,
        "requests": 0,
        "elapsed_s": 0.0,
        "written": False,
        "check": None,
        "blocked": None,
        "error": None,
    }
    daily = _Daily(transport, store, history_store, batch_id, result)
    try:
        history_store.ensure_tables()
        store.ensure_tables()
        ranking_page, ranking = daily.ranking()
        result.update(
            rating_date=ranking.rating_date.isoformat(),
            page_created_at=ranking.page_created_at.isoformat(),
            fetched_at=ranking_page.fetched_at.isoformat(),
            levels_matched_pct=ranking.levels_matched_pct,
            elo_precise_matched=ranking.elo_precise_matched,
        )
        same, previous = store.snapshot_counts(ranking.rating_date)
        # #1465: the rating date is already stored with its /Results — the
        # 4-hourly re-run does not fetch /Results again. Equality of dates on
        # purpose: while /Results runs ahead of /Ranking (M-09) the re-run still
        # fetches it — skipping on "a newer date is stored" would miss /Results
        # dates that appear before /Ranking catches up.
        result["results_skipped"] = same is not None and store.results_present(ranking.rating_date)
        if not result["results_skipped"]:
            results_page, results = daily.results(
                ranking.rating_date, results_retries, results_retry_pause, sleep
            )
            result["results_rating_date"] = results.rating_date.isoformat()
        check_completeness(ranking.elo_rows, same, previous)
        result["same_date"] = same is not None

        common = {"rating_date": ranking.rating_date, "page_created_at": ranking.page_created_at,
                  "fetched_at": ranking_page.fetched_at}
        snapshot = [daily.row(**common, **row) for row in ranking.rows]
        result["snapshot_rows"] = store.replace_snapshot(ranking.rating_date, snapshot)
        result["rows"], result["provisional"] = ranking.elo_rows, ranking.provisional
        if not result["results_skipped"]:
            common = {"rating_date": results.rating_date, "page_created_at": results.page_created_at,
                      "fetched_at": results_page.fetched_at}
            store.merge_results([daily.row(**common, **row) for row in results.rows])
            result.update(
                results_rows=len(results.rows),
                results_final=sum(row["is_final"] for row in results.rows),
                results_duplicates=results.duplicates,
            )
        result["written"] = True
        logger.info("ClubElo daily written: %s", {k: result[k] for k in (
            "rating_date", "rows", "provisional", "same_date", "results_rows")})
        result["wire_bytes_daily"] = transport.wire_bytes

        if result["same_date"]:
            logger.info("ClubElo rating date %s unchanged: no new history slugs", result["rating_date"])
        else:
            daily.run.rating_date = ranking.rating_date
            result.update(history.collect_new_slugs(daily.run, ranking.linked_slugs,
                                                    limit=new_slugs_limit))
        daily.fixtures(ranking.rating_date if result["results_skipped"] else None)
    except ClubEloBlocked as exc:
        result["blocked"] = str(exc)
        logger.error("ClubElo blocked us, daily run stopped: %s", exc)
    except (LayoutChanged, GuardRefused, DatesDiffer) as exc:
        result["check"] = str(exc)
        logger.error("ClubElo daily check failed, nothing written: %s", exc)
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        logger.error("ClubElo daily failed: %s", result["error"], exc_info=True)
    finally:
        if not result["wire_bytes_daily"]:
            result["wire_bytes_daily"] = transport.wire_bytes
        result["wire_bytes"] = transport.wire_bytes
        result["requests"] = transport.requests
        result["elapsed_s"] = round(clock() - started, 1)
    return result


def exit_code(result: Dict[str, Any]) -> int:
    """0 only when the snapshot and results are written and no new slug failed."""

    failed = (
        not result.get("written")
        or result.get("check")
        or result.get("error")
        or result.get("blocked")
        or result.get("history_new_failed", 0) > 0
    )
    return 1 if failed else 0


def run_default() -> Dict[str, Any]:
    """Production wiring: a requests session and the Iceberg stores."""

    import requests

    store = IcebergDailyStore()
    history_store = None
    clean_exit = False
    try:
        history_store = history.IcebergHistoryStore()
        with requests.Session() as session, ClubEloTransport(session) as transport:
            result = run_daily(transport, store, history_store)
        clean_exit = True
        return result
    finally:
        history_closed_ok = False
        try:
            if history_store is not None:
                history._close_store(history_store, active_exc=not clean_exit)
            history_closed_ok = True
        finally:
            history._close_store(store, active_exc=(not clean_exit) or (not history_closed_ok))
