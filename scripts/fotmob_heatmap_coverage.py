#!/usr/bin/env python3
"""Read-only FotMob historical heatmap coverage audit CLI (#2368).

Queries live Bronze strictly via ``TRINO_USER=src_fotmob`` using partition-pruned
SELECT-only queries, builds the versioned coverage reconciliation report, and
writes outputs atomically. Never mutates Bronze or calls FotMob HTTP.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from scrapers.base.atomic_state import atomic_write_json
from scrapers.fotmob.heatmap_coverage import (
    MatchCoverageInput,
    build_backfill_queues,
    build_coverage_report,
)


REQUIRED_TRINO_USER = "src_fotmob"
DEFAULT_CHUNK_SIZE = 15


def build_strided_chunks(
    competitions: list[tuple[int, str]], chunk_size: int
) -> list[list[tuple[int, str]]]:
    """Distribute competitions round-robin across chunks so large low-ID leagues spread evenly."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if not competitions:
        return []
    num_chunks = (len(competitions) + chunk_size - 1) // chunk_size
    return [competitions[i::num_chunks] for i in range(num_chunks)]


def validate_trino_user(user: str | None) -> str:
    """Enforce read-only FotMob audit attribution strictly as ``src_fotmob``."""
    normalized = str(user or "").strip()
    if normalized != REQUIRED_TRINO_USER:
        raise ValueError(
            f"TRINO_USER must be '{REQUIRED_TRINO_USER}' for FotMob Bronze audits, "
            f"got {normalized!r}"
        )
    return normalized


def _git_sha() -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
            timeout=5,
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return "unknown"


def _connect_trino(*, catalog: str, schema: str, query_max_run_time: str) -> Any:
    import trino
    from trino.auth import BasicAuthentication

    user = validate_trino_user(os.environ.get("TRINO_USER", REQUIRED_TRINO_USER))
    host = os.environ.get("TRINO_HOST", "trino").strip()
    if not host:
        raise ValueError("TRINO_HOST must not be empty")
    port = int(os.environ.get("TRINO_PORT", "8443"))
    password = os.environ.get("TRINO_PASSWORD", "")
    http_scheme = os.environ.get("TRINO_HTTP_SCHEME", "https").strip()
    verify = os.environ.get("TRINO_TLS_VERIFY", "false").strip().lower() not in {
        "0",
        "false",
        "no",
    }
    kwargs: dict[str, Any] = {
        "host": host,
        "port": port,
        "user": user,
        "catalog": catalog,
        "schema": schema,
        "http_scheme": http_scheme,
        "verify": verify,
        "source": "fotmob:2368:coverage_cli",
        "request_timeout": (3, 55),
        "max_attempts": 1,
        "session_properties": {
            "enable_dynamic_filtering": "false",
            "query_max_run_time": query_max_run_time,
        },
    }
    if password:
        kwargs["auth"] = BasicAuthentication(user, password)
    return trino.dbapi.connect(**kwargs)


def _fetch_included_competitions(
    cursor: Any, catalog: str, schema: str
) -> tuple[list[tuple[int, str]], str]:
    cursor.execute(
        f"""
        SELECT CAST(competition_id AS BIGINT) AS competition_id,
               coalesce(profile_name, catalog_name, '') AS competition_name
        FROM {catalog}.{schema}.fotmob_competition_scope_observations_current
        WHERE decision = 'included'
        ORDER BY CAST(competition_id AS BIGINT)
        """
    )
    rows = [(int(r[0]), str(r[1] or "")) for r in cursor.fetchall()]
    return rows, str(cursor.query_id or "")


def _fetch_chunk_items(
    cursor: Any,
    catalog: str,
    schema: str,
    chunk: list[tuple[int, str]],
    *,
    min_year: str | None = None,
) -> tuple[list[MatchCoverageInput], str]:
    comp_names = {cid: name for cid, name in chunk}
    int_in = ",".join(str(cid) for cid in comp_names)
    str_in = ",".join(f"'{cid}'" for cid in comp_names)
    year_filter_m = (
        f"AND substr(m.utc_time, 1, 4) >= '{min_year}'" if min_year else ""
    )
    year_filter_p = (
        f"AND substr(p.utc_time, 1, 4) >= '{min_year}'" if min_year else ""
    )
    sql = f"""
        WITH denom AS (
            SELECT
                m.match_id,
                min(m.competition_id) AS competition_id,
                min_by(m.source_season_key, m.utc_time) AS source_season_key,
                min(m.utc_time) AS utc_time
            FROM {catalog}.{schema}.fotmob_matches_current m
            WHERE m.competition_id IN ({int_in})
              AND m.finished = true
              AND coalesce(m.cancelled, false) = false
              {year_filter_m}
            GROUP BY m.match_id
        ),
        latest_parent AS (
            SELECT
                p.match_id,
                CASE
                    WHEN strpos(p.payload_json, '"heatmapUrl"') > 0
                     AND NULLIF(json_extract_scalar(p.payload_json, '$.content.heatmapUrl'), '') IS NOT NULL
                    THEN true ELSE false
                END AS has_heatmap_url,
                row_number() OVER (
                    PARTITION BY p.match_id ORDER BY p._observed_at DESC, p._ingested_at DESC
                ) AS rn
            FROM {catalog}.{schema}.fotmob_match_payloads p
            WHERE p.competition_id IN ({str_in})
              {year_filter_p}
        ),
        parent_man AS (
            SELECT
                CAST(entity_id AS BIGINT) AS match_id,
                max_by(status, completed_at) AS parent_manifest_status
            FROM {catalog}.{schema}.fotmob_ingest_manifest
            WHERE target_type = 'match'
              AND competition_id IN ({str_in})
            GROUP BY 1
        ),
        hm_assets AS (
            SELECT
                match_id,
                outcome AS asset_outcome,
                player_count AS asset_player_count,
                circle_count AS asset_circle_count,
                content_hash AS asset_content_hash,
                raw_uri AS asset_raw_uri
            FROM {catalog}.{schema}.fotmob_heatmap_assets_current
            WHERE competition_id IN ({int_in})
        ),
        hm_points AS (
            SELECT match_id, count(*) AS points_count
            FROM {catalog}.{schema}.fotmob_heatmap_points_current
            WHERE competition_id IN ({int_in})
            GROUP BY 1
        ),
        hm_ident AS (
            SELECT match_id, count(*) AS identity_rows_count
            FROM {catalog}.{schema}.fotmob_heatmap_player_identities_current
            WHERE competition_id IN ({int_in})
            GROUP BY 1
        ),
        hm_man AS (
            SELECT
                CAST(entity_id AS BIGINT) AS match_id,
                max_by(status, completed_at) AS hm_status,
                max_by(error_code, completed_at) AS hm_error_code,
                max_by(http_status, completed_at) AS hm_http_status,
                max_by(content_hash, completed_at) AS hm_content_hash,
                max_by(raw_uri, completed_at) AS hm_raw_uri
            FROM {catalog}.{schema}.fotmob_ingest_manifest
            WHERE target_type = 'heatmap'
              AND competition_id IN ({str_in})
            GROUP BY 1
        )
        SELECT
            d.competition_id,
            d.source_season_key,
            d.match_id,
            d.utc_time,
            CASE WHEN lp.match_id IS NOT NULL THEN true ELSE false END AS has_parent_payload,
            pm.parent_manifest_status,
            coalesce(lp.has_heatmap_url, false) AS has_heatmap_url,
            a.asset_outcome,
            a.asset_player_count,
            a.asset_circle_count,
            a.asset_content_hash,
            a.asset_raw_uri,
            coalesce(pt.points_count, 0) AS points_count,
            hm.hm_status,
            hm.hm_error_code,
            hm.hm_http_status,
            hm.hm_content_hash,
            hm.hm_raw_uri,
            coalesce(idn.identity_rows_count, 0) AS identity_rows_count
        FROM denom d
        LEFT JOIN latest_parent lp ON d.match_id = lp.match_id AND lp.rn = 1
        LEFT JOIN parent_man pm ON d.match_id = pm.match_id
        LEFT JOIN hm_assets a ON d.match_id = a.match_id
        LEFT JOIN hm_points pt ON d.match_id = pt.match_id
        LEFT JOIN hm_ident idn ON d.match_id = idn.match_id
        LEFT JOIN hm_man hm ON d.match_id = hm.match_id
    """
    cursor.execute(sql)
    items = [
        MatchCoverageInput(
            competition_id=int(row[0]),
            competition_name=comp_names.get(int(row[0]), ""),
            source_season_key=str(row[1] or ""),
            match_id=int(row[2]),
            utc_time=str(row[3]) if row[3] is not None else None,
            has_parent_payload=bool(row[4]),
            parent_manifest_status=str(row[5]) if row[5] is not None else None,
            has_heatmap_url=bool(row[6]),
            asset_outcome=str(row[7]) if row[7] is not None else None,
            asset_player_count=int(row[8]) if row[8] is not None else None,
            asset_circle_count=int(row[9]) if row[9] is not None else None,
            asset_content_hash=str(row[10]) if row[10] is not None else None,
            asset_raw_uri=str(row[11]) if row[11] is not None else None,
            points_count=int(row[12] or 0),
            heatmap_manifest_status=str(row[13]) if row[13] is not None else None,
            heatmap_manifest_error_code=str(row[14]) if row[14] is not None else None,
            heatmap_manifest_http_status=int(row[15]) if row[15] is not None else None,
            heatmap_manifest_content_hash=str(row[16]) if row[16] is not None else None,
            heatmap_manifest_raw_uri=str(row[17]) if row[17] is not None else None,
            identity_rows_count=int(row[18] or 0),
        )
        for row in cursor.fetchall()
    ]
    return items, str(cursor.query_id or "")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--queue-output", type=Path, default=None)
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--min-year", default=None)
    parser.add_argument("--query-max-run-time", default="45s")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    user = validate_trino_user(os.environ.get("TRINO_USER", REQUIRED_TRINO_USER))
    if args.chunk_size <= 0:
        raise ValueError("--chunk-size must be positive")
    if args.min_year is not None and (
        len(args.min_year) != 4 or not args.min_year.isdigit()
    ):
        raise ValueError("--min-year must be a 4-digit year")

    query_ids: list[str] = []
    all_items: list[MatchCoverageInput] = []
    with closing(
        _connect_trino(
            catalog=args.catalog,
            schema=args.schema,
            query_max_run_time=args.query_max_run_time,
        )
    ) as conn:
        with closing(conn.cursor()) as cur:
            competitions, scope_qid = _fetch_included_competitions(
                cur, args.catalog, args.schema
            )
            if scope_qid:
                query_ids.append(scope_qid)
            chunks = build_strided_chunks(competitions, args.chunk_size)
            for idx, chunk in enumerate(chunks, start=1):
                chunk_items, qid = _fetch_chunk_items(
                    cur,
                    args.catalog,
                    args.schema,
                    chunk,
                    min_year=args.min_year,
                )
                if qid:
                    query_ids.append(qid)
                all_items.extend(chunk_items)
                print(
                    f"[fotmob_heatmap_coverage] chunk {idx}/{len(chunks)} "
                    f"comps={len(chunk)} matches={len(chunk_items)} qid={qid}",
                    file=sys.stderr,
                    flush=True,
                )

    # Deduplicate across competitions only if a match ever appeared in multiple chunks.
    deduped_by_id: dict[int, MatchCoverageInput] = {}
    for item in all_items:
        deduped_by_id.setdefault(item.match_id, item)
    items = list(deduped_by_id.values())

    report = build_coverage_report(
        items,
        generated_at=datetime.now(timezone.utc).isoformat(),
        git_sha=_git_sha(),
        trino_user=user,
        query_ids=query_ids,
    )
    atomic_write_json(args.output, report)
    if args.queue_output is not None:
        queues = build_backfill_queues(items)
        atomic_write_json(args.queue_output, queues)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
