#!/usr/bin/env python3
"""One-off loader for the 2000–2025 ClubElo historical archive (#2567).

Loads the verified official ClubElo slice (2000-07-01 .. 2025-06-01, 599
bi-monthly snapshots, 245,033 rows, 895 clubs, 19 European countries) from the
MIT-licensed ``xgabora/Club-Football-Match-Data`` dataset (pinned commit and
SHA-256) into a dedicated Bronze Iceberg archive table:

    iceberg.bronze.clubelo_github_elo_archive

Rows after 2025-06-01 (28,939 rows) are strictly excluded because the upstream
author generated them with a provisional formula rather than official ClubElo
snapshots.

Existing ClubElo Bronze tables are never modified (``verify`` reads
``clubelo_team_history`` read-only for spot-check parity). All Trino queries
run as ``src_clubelo`` and the single bulk Arrow append stamps the Iceberg
snapshot with ``dpf.source=clubelo`` via ``ClubEloIcebergWriter`` (#2132).

Usage (from the host with Trino on 127.0.0.1:8082, Lakekeeper on 127.0.0.1:8181,
and SeaweedFS S3 on 127.0.0.1:8333):
    export TRINO_HOST=127.0.0.1 TRINO_PORT=8082
    export ICEBERG_REST_URI=http://127.0.0.1:8181/catalog
    export S3_ENDPOINT=http://127.0.0.1:8333
    # Supply TRINO_SRC_CLUBELO_PASSWORD, S3_ACCESS_KEY, S3_SECRET_KEY in env.
    python scripts/clubelo_load_github_archive.py load --csv /path/to/EloRatings.csv --dry-run
    python scripts/clubelo_load_github_archive.py load --csv /path/to/EloRatings.csv
    python scripts/clubelo_load_github_archive.py verify
"""

from __future__ import annotations

import argparse
import collections
import contextlib
import csv
import datetime as dt
import hashlib
import io
import math
import os
import sys
import warnings
from pathlib import Path
from typing import Any, Dict, Tuple

import pyarrow as pa

warnings.filterwarnings("ignore", message="Unverified HTTPS request")

CATALOG = "iceberg"
DATABASE = "bronze"
TABLE = "clubelo_github_elo_archive"
FULL_TABLE = f"{CATALOG}.{DATABASE}.{TABLE}"
PARITY_TABLE = f"{CATALOG}.{DATABASE}.clubelo_team_history"

SOURCE_REPO = "xgabora/Club-Football-Match-Data"
SOURCE_COMMIT = "25882a58a736daf7ece3781940eac17ae1117a66"
SOURCE_FILE_PATH = "data/EloRatings.csv"
EXPECTED_FILE_BYTES = 11057235
EXPECTED_FILE_SHA256 = (
    "1bbd3f8b171407483cf6e0a5a37fa983b9e9bf53a62a92f537bbe40d7dbb36f1"
)

# Official ClubElo snapshots stop on 2025-06-01; rows after that date are
# upstream provisional estimates and must never be loaded.
CUTOFF_DATE = dt.date(2025, 6, 1)
FIRST_DATE = dt.date(2000, 7, 1)
LAST_DATE = dt.date(2025, 6, 1)

EXPECTED_TOTAL_ROWS = 273972
EXPECTED_KEPT_ROWS = 245033
EXPECTED_SKIPPED_ROWS = 28939
EXPECTED_DATES = 599
EXPECTED_CLUBS = 895
EXPECTED_COUNTRIES = 19
MIN_ROWS_PER_DATE = 350

MODEL_VERSION = "api-legacy-mirror"
SOURCE = "clubelo_github_xgabora"
BATCH_ID = "clubelo-xgabora-archive-20261207"
CSV_COLUMNS = ("date", "club", "country", "elo")
EXPECTED_SNAPSHOT_SOURCE = "clubelo"

# Exact parity spot-checks against our legacy official ClubElo API archive.
PARITY_SPOT_CHECKS = (
    ("Arsenal", dt.date(2023, 5, 1), 1921.98),
    ("Arsenal", dt.date(2024, 5, 1), 1945.49),
    ("Arsenal", dt.date(2025, 5, 1), 1997.35),
)
PARITY_TOLERANCE = 0.005

SCHEMA = pa.schema(
    [
        ("rating_date", pa.date32()),
        ("club", pa.string()),
        ("country", pa.string()),
        ("elo", pa.float64()),
        ("source_repo", pa.string()),
        ("source_commit", pa.string()),
        ("source_file_sha256", pa.string()),
        ("model_version", pa.string()),
        ("_source", pa.string()),
        ("_ingested_at", pa.timestamp("us")),
        ("_batch_id", pa.string()),
    ]
)


def _ensure_repo_on_path() -> None:
    repo_root = os.fspath(Path(__file__).resolve().parents[1])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)


def _build_writer():
    _ensure_repo_on_path()
    from scrapers.clubelo.iceberg_writer import ClubEloIcebergWriter

    return ClubEloIcebergWriter()


def _build_trino_manager():
    _ensure_repo_on_path()
    from scrapers.clubelo.trino_client import ClubEloTrinoTableManager

    return ClubEloTrinoTableManager()


@contextlib.contextmanager
def _writer_session(writer=None):
    owned = writer is None
    active = _build_writer() if owned else writer
    clean_exit = False
    try:
        yield active
        clean_exit = True
    finally:
        if owned:
            closer = getattr(active, "close", None)
            if callable(closer):
                if clean_exit:
                    closer()
                else:
                    try:
                        closer()
                    except Exception:
                        pass


@contextlib.contextmanager
def _trino_session(trino=None):
    owned = trino is None
    active = _build_trino_manager() if owned else trino
    clean_exit = False
    try:
        yield active
        clean_exit = True
    finally:
        if owned:
            closer = getattr(active, "close", None)
            if callable(closer):
                if clean_exit:
                    closer()
                else:
                    try:
                        closer()
                    except Exception:
                        pass


def _utc_naive(ts: dt.datetime) -> dt.datetime:
    if ts.tzinfo is not None:
        return ts.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return ts


def parse_and_validate_csv(
    csv_path: Path | str,
    ingested_at: dt.datetime,
    *,
    verify_pin: bool = True,
) -> Tuple[pa.Table, Dict[str, Any]]:
    """Read, validate, filter (<= CUTOFF_DATE) and type EloRatings.csv.

    Fails closed on any SHA-256 mismatch (when ``verify_pin=True``), schema
    drift, blank identifiers, non-finite/out-of-range Elo, or duplicate
    ``(rating_date, club)`` keys.
    """
    path = Path(csv_path)
    raw_bytes = path.read_bytes()
    file_bytes = len(raw_bytes)
    file_sha256 = hashlib.sha256(raw_bytes).hexdigest()

    if verify_pin:
        if file_bytes != EXPECTED_FILE_BYTES:
            raise ValueError(
                f"{path.name}: expected {EXPECTED_FILE_BYTES} bytes, got {file_bytes}"
            )
        if file_sha256 != EXPECTED_FILE_SHA256:
            raise ValueError(
                f"{path.name}: SHA-256 mismatch: expected {EXPECTED_FILE_SHA256}, "
                f"got {file_sha256}"
            )

    text = raw_bytes.decode("utf-8")
    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames is None or tuple(reader.fieldnames) != CSV_COLUMNS:
        raise ValueError(
            f"{path.name}: unexpected header {reader.fieldnames!r}, "
            f"expected {list(CSV_COLUMNS)!r}"
        )

    rating_dates: list[dt.date] = []
    clubs: list[str] = []
    countries: list[str] = []
    elos: list[float] = []

    seen_keys: set[tuple[dt.date, str]] = set()
    per_date: collections.Counter[dt.date] = collections.Counter()
    unique_clubs: set[str] = set()
    unique_countries: set[str] = set()

    total_rows = 0
    skipped_rows = 0

    for line_no, row in enumerate(reader, start=2):
        if None in row or any(v is None for v in row.values()):
            raise ValueError(f"{path.name}:{line_no}: malformed CSV row {row!r}")
        total_rows += 1

        raw_date = row["date"].strip()
        try:
            rating_date = dt.date.fromisoformat(raw_date)
        except ValueError as exc:
            raise ValueError(
                f"{path.name}:{line_no}: invalid ISO date {raw_date!r}"
            ) from exc

        club = row["club"].strip()
        country = row["country"].strip()
        if not club or not country:
            raise ValueError(
                f"{path.name}:{line_no}: blank club or country ({club!r}, {country!r})"
            )

        raw_elo = row["elo"].strip()
        try:
            elo = float(raw_elo)
        except ValueError as exc:
            raise ValueError(
                f"{path.name}:{line_no}: invalid Elo {raw_elo!r}"
            ) from exc
        if not math.isfinite(elo) or not (0.0 < elo < 5000.0):
            raise ValueError(
                f"{path.name}:{line_no}: out-of-range Elo {raw_elo!r}"
            )

        if rating_date > CUTOFF_DATE:
            skipped_rows += 1
            continue

        key = (rating_date, club)
        if key in seen_keys:
            raise ValueError(
                f"{path.name}:{line_no}: duplicate (date, club) key {key!r}"
            )
        seen_keys.add(key)

        rating_dates.append(rating_date)
        clubs.append(club)
        countries.append(country)
        elos.append(elo)
        per_date[rating_date] += 1
        unique_clubs.add(club)
        unique_countries.add(country)

    kept_rows = len(rating_dates)
    if kept_rows == 0:
        raise ValueError(f"{path.name}: 0 rows remain at or before {CUTOFF_DATE}")

    first_date = min(per_date)
    last_date = max(per_date)
    min_per_date = min(per_date.values())
    max_per_date = max(per_date.values())

    summary: Dict[str, Any] = {
        "file_bytes": file_bytes,
        "file_sha256": file_sha256,
        "total_rows": total_rows,
        "kept_rows": kept_rows,
        "skipped_rows": skipped_rows,
        "dates": len(per_date),
        "first_date": first_date,
        "last_date": last_date,
        "clubs": len(unique_clubs),
        "countries": len(unique_countries),
        "min_rows_per_date": min_per_date,
        "max_rows_per_date": max_per_date,
        "min_elo": min(elos),
        "max_elo": max(elos),
    }

    if verify_pin:
        checks = [
            (total_rows == EXPECTED_TOTAL_ROWS, f"total_rows={total_rows} != {EXPECTED_TOTAL_ROWS}"),
            (kept_rows == EXPECTED_KEPT_ROWS, f"kept_rows={kept_rows} != {EXPECTED_KEPT_ROWS}"),
            (skipped_rows == EXPECTED_SKIPPED_ROWS, f"skipped_rows={skipped_rows} != {EXPECTED_SKIPPED_ROWS}"),
            (len(per_date) == EXPECTED_DATES, f"dates={len(per_date)} != {EXPECTED_DATES}"),
            (first_date == FIRST_DATE, f"first_date={first_date} != {FIRST_DATE}"),
            (last_date == LAST_DATE, f"last_date={last_date} != {LAST_DATE}"),
            (len(unique_clubs) == EXPECTED_CLUBS, f"clubs={len(unique_clubs)} != {EXPECTED_CLUBS}"),
            (len(unique_countries) == EXPECTED_COUNTRIES, f"countries={len(unique_countries)} != {EXPECTED_COUNTRIES}"),
            (min_per_date >= MIN_ROWS_PER_DATE, f"min_rows_per_date={min_per_date} < {MIN_ROWS_PER_DATE}"),
        ]
        failures = [msg for ok, msg in checks if not ok]
        if failures:
            raise ValueError(
                f"{path.name}: pinned dataset invariant mismatch: " + "; ".join(failures)
            )

    ts_naive = _utc_naive(ingested_at)
    arrow_table = pa.Table.from_pydict(
        {
            "rating_date": rating_dates,
            "club": clubs,
            "country": countries,
            "elo": elos,
            "source_repo": [SOURCE_REPO] * kept_rows,
            "source_commit": [SOURCE_COMMIT] * kept_rows,
            "source_file_sha256": [file_sha256] * kept_rows,
            "model_version": [MODEL_VERSION] * kept_rows,
            "_source": [SOURCE] * kept_rows,
            "_ingested_at": [ts_naive] * kept_rows,
            "_batch_id": [BATCH_ID] * kept_rows,
        },
        schema=SCHEMA,
    )
    return arrow_table, summary


def load_archive(writer, arrow_table: pa.Table, summary: Dict[str, Any]) -> int:
    """Create the target table if absent and append all rows in one snapshot.

    Refuses to write if the table already contains any rows.
    """
    _ensure_repo_on_path()
    from scrapers.base.pyiceberg_writer import WriteSpec

    writer.ensure_table(DATABASE, TABLE, SCHEMA)
    existing = writer.scan_keys(DATABASE, TABLE, ("rating_date",)).num_rows
    if existing:
        state = (
            "complete"
            if existing == arrow_table.num_rows
            else "PARTIAL (interrupted load?)"
        )
        print(
            f"ERROR: {FULL_TABLE} already has {existing} rows of {arrow_table.num_rows} "
            f"expected — {state}; one-batch load refused. This script never removes "
            "rows: a repeat/cleanup is an owner decision.",
            file=sys.stderr,
        )
        return 1

    spec = WriteSpec(
        database=DATABASE,
        table=TABLE,
        mode="append",
        natural_key=(),
        scope_filter={},
        source=EXPECTED_SNAPSHOT_SOURCE,
        batch_id=BATCH_ID,
    )
    writer.commit_batch(arrow_table.to_pylist(), spec)

    loaded = writer.scan_keys(DATABASE, TABLE, ("rating_date",))
    loaded_rows = loaded.num_rows
    loaded_dates = len(set(loaded["rating_date"].to_pylist()))
    print(
        f"loaded: table={FULL_TABLE} rows={loaded_rows} (expected {arrow_table.num_rows}) "
        f"dates={loaded_dates} (expected {summary['dates']})"
    )
    if loaded_rows != arrow_table.num_rows or loaded_dates != summary["dates"]:
        print("ERROR: loaded totals differ from validated CSV totals", file=sys.stderr)
        return 1
    return 0


def verify_archive(trino_or_writer) -> int:
    """Run readback, DQ, snapshot-stamp, and legacy-parity checks."""
    trino = (
        trino_or_writer._get_trino_manager()
        if hasattr(trino_or_writer, "_get_trino_manager")
        else trino_or_writer
    )
    problems: list[str] = []

    (
        row_count,
        date_count,
        dmin,
        dmax,
        club_count,
        country_count,
        null_rows,
        distinct_models,
        distinct_sources,
        distinct_batches,
        distinct_commits,
        distinct_shas,
    ) = trino.execute_query(
        f"""
        SELECT
            count(*),
            count(DISTINCT rating_date),
            min(rating_date),
            max(rating_date),
            count(DISTINCT club),
            count(DISTINCT country),
            count_if(
                rating_date IS NULL
                OR club IS NULL OR club = ''
                OR country IS NULL OR country = ''
                OR elo IS NULL OR is_nan(elo) OR is_infinite(elo)
                OR source_repo IS NULL
                OR source_commit IS NULL
                OR source_file_sha256 IS NULL
                OR model_version IS NULL
                OR _source IS NULL
                OR _ingested_at IS NULL
                OR _batch_id IS NULL
            ),
            array_agg(DISTINCT model_version),
            array_agg(DISTINCT _source),
            array_agg(DISTINCT _batch_id),
            array_agg(DISTINCT source_commit),
            array_agg(DISTINCT source_file_sha256)
        FROM {FULL_TABLE}
        """
    )[0]

    min_per_date, max_per_date = trino.execute_query(
        f"""
        SELECT min(n), max(n)
        FROM (SELECT rating_date, count(*) AS n FROM {FULL_TABLE} GROUP BY rating_date)
        """
    )[0]

    dup_keys = trino.execute_query(
        f"""
        SELECT count(*)
        FROM (
            SELECT rating_date, club
            FROM {FULL_TABLE}
            GROUP BY rating_date, club
            HAVING count(*) > 1
        )
        """
    )[0][0]

    snap_rows = trino.execute_query(
        f"""
        SELECT snapshot_id, operation, summary
        FROM {CATALOG}.{DATABASE}."{TABLE}$snapshots"
        ORDER BY committed_at DESC
        LIMIT 5
        """
    )

    print(
        f"{FULL_TABLE}: rows={row_count} dates={date_count} ({dmin}..{dmax}) "
        f"clubs={club_count} countries={country_count} "
        f"rows_per_date={min_per_date}..{max_per_date} "
        f"null_rows={null_rows} dup_keys={dup_keys} snapshots={len(snap_rows)}"
    )

    if row_count != EXPECTED_KEPT_ROWS:
        problems.append(f"rows={row_count}, expected {EXPECTED_KEPT_ROWS}")
    if date_count != EXPECTED_DATES or dmin != FIRST_DATE or dmax != LAST_DATE:
        problems.append(
            f"dates={date_count} ({dmin}..{dmax}), expected {EXPECTED_DATES} ({FIRST_DATE}..{LAST_DATE})"
        )
    if club_count != EXPECTED_CLUBS:
        problems.append(f"clubs={club_count}, expected {EXPECTED_CLUBS}")
    if country_count != EXPECTED_COUNTRIES:
        problems.append(f"countries={country_count}, expected {EXPECTED_COUNTRIES}")
    if (min_per_date or 0) < MIN_ROWS_PER_DATE:
        problems.append(f"min_rows_per_date={min_per_date} < {MIN_ROWS_PER_DATE}")
    if null_rows != 0:
        problems.append(f"null_rows={null_rows}, expected 0")
    if dup_keys != 0:
        problems.append(f"dup_keys={dup_keys}, expected 0")
    if list(distinct_models or []) != [MODEL_VERSION]:
        problems.append(f"model_version={distinct_models!r}, expected {[MODEL_VERSION]!r}")
    if list(distinct_sources or []) != [SOURCE]:
        problems.append(f"_source={distinct_sources!r}, expected {[SOURCE]!r}")
    if list(distinct_batches or []) != [BATCH_ID]:
        problems.append(f"_batch_id={distinct_batches!r}, expected {[BATCH_ID]!r}")
    if list(distinct_commits or []) != [SOURCE_COMMIT]:
        problems.append(f"source_commit={distinct_commits!r}, expected {[SOURCE_COMMIT]!r}")
    if list(distinct_shas or []) != [EXPECTED_FILE_SHA256]:
        problems.append(
            f"source_file_sha256={distinct_shas!r}, expected {[EXPECTED_FILE_SHA256]!r}"
        )

    if not snap_rows:
        problems.append("no Iceberg snapshots found")
    else:
        latest_snap_id, latest_op, latest_summary = snap_rows[0]
        snap_source = (
            latest_summary.get("dpf.source")
            if isinstance(latest_summary, dict)
            else None
        )
        print(
            f"latest_snapshot: id={latest_snap_id} operation={latest_op} "
            f"dpf.source={snap_source!r}"
        )
        if snap_source != EXPECTED_SNAPSHOT_SOURCE:
            problems.append(
                f"latest snapshot {latest_snap_id} has dpf.source={snap_source!r}, "
                f"expected {EXPECTED_SNAPSHOT_SOURCE!r}"
            )

    # Spot-check parity against official legacy ClubElo API history.
    for club, check_date, expected_elo in PARITY_SPOT_CHECKS:
        date_iso = check_date.isoformat()
        arch_rows = trino.execute_query(
            f"SELECT elo FROM {FULL_TABLE} "
            f"WHERE club = '{club}' AND rating_date = DATE '{date_iso}'"
        )
        legacy_rows = trino.execute_query(
            f"SELECT ROUND(elo, 2) FROM {PARITY_TABLE} "
            f"WHERE team = '{club}' "
            f"AND DATE(\"from\") <= DATE '{date_iso}' AND DATE(\"to\") >= DATE '{date_iso}'"
        )
        if len(arch_rows) != 1:
            problems.append(
                f"parity archive row count for ({club}, {date_iso}) = {len(arch_rows)}, expected 1"
            )
            continue
        arch_elo = float(arch_rows[0][0])
        if abs(arch_elo - expected_elo) > PARITY_TOLERANCE:
            problems.append(
                f"parity ({club}, {date_iso}): archive={arch_elo} != expected {expected_elo}"
            )
        if len(legacy_rows) != 1:
            problems.append(
                f"parity legacy row count for ({club}, {date_iso}) = {len(legacy_rows)}, expected 1"
            )
            continue
        legacy_elo = float(legacy_rows[0][0])
        diff = abs(arch_elo - legacy_elo)
        print(
            f"parity: ({club}, {date_iso}) archive={arch_elo:.2f} "
            f"team_history={legacy_elo:.2f} diff={diff:.2f}"
        )
        if diff > PARITY_TOLERANCE:
            problems.append(
                f"parity ({club}, {date_iso}): archive={arch_elo:.2f} vs "
                f"team_history={legacy_elo:.2f} (diff={diff:.2f})"
            )

    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    return 1 if problems else 0


def cmd_load(args: argparse.Namespace) -> int:
    ingested_at = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    try:
        arrow_table, summary = parse_and_validate_csv(
            args.csv, ingested_at, verify_pin=True
        )
    except (OSError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"validated: file={args.csv} bytes={summary['file_bytes']} "
        f"sha256={summary['file_sha256'][:12]} "
        f"kept={summary['kept_rows']} skipped_post_cutoff={summary['skipped_rows']} "
        f"dates={summary['dates']} ({summary['first_date']}..{summary['last_date']}) "
        f"clubs={summary['clubs']} countries={summary['countries']}"
    )
    if args.dry_run:
        print(
            f"dry-run: would create {FULL_TABLE} (if absent) and append "
            f"{arrow_table.num_rows} rows in 1 bulk Arrow snapshot "
            f"(model_version={MODEL_VERSION}, _source={SOURCE}, _batch_id={BATCH_ID})"
        )
        return 0

    with _writer_session() as writer:
        return load_archive(writer, arrow_table, summary)


def cmd_verify(_args: argparse.Namespace) -> int:
    with _trino_session() as trino:
        return verify_archive(trino)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_load = sub.add_parser("load", help="Validate pinned CSV and load into Bronze")
    p_load.add_argument("--csv", required=True, help="Local path to EloRatings.csv")
    p_load.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate CSV and print load plan without connecting to Trino/Iceberg",
    )
    p_load.set_defaults(func=cmd_load)

    p_verify = sub.add_parser("verify", help="Verify loaded Bronze archive table")
    p_verify.set_defaults(func=cmd_verify)

    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
