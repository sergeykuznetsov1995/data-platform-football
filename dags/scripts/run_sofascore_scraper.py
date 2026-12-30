#!/usr/bin/env python3
"""
SofaScore Scraper Runner Script
===============================

Standalone script to run SofaScore scraper.
Called from Airflow via BashOperator to avoid memory issues with PythonOperator.

Supported entities:
- ``schedule``        : per-round schedule + final scores (default)
- ``league_table``    : standings snapshot
- ``match_capture``   : canonical raw-first per-event engine. One warmed
                       session jointly captures event, lineups/ratings,
                       player/team statistics, shotmap and incidents, then
                       incrementally merges every table by its natural key.
- ``player_ratings``, ``shotmap``, ``event_player_stats``, ``match_stats``:
                       compatibility aliases of ``match_capture``; they never
                       invoke a standalone endpoint runner.
- ``player_capture``  : shared profile and target-season statistics engine.

Exit codes:
    0 — scrape completed successfully (>= 1 row written)
    1 — hard failure (exception raised, runner crashed, or a CLI parse error)
    2 — capture could not produce a publishable result; Airflow propagates it
        as a producer failure
    3 — an Iceberg replace/completeness guard refused a write.
"""

import argparse
import json
import logging
import math
import os
import sys
import tempfile
import time
import warnings
from collections import Counter
from collections.abc import Mapping
from datetime import datetime, timezone
from decimal import Decimal
from numbers import Integral, Real
from pathlib import Path
from typing import Any, List, Optional

warnings.filterwarnings("ignore", category=DeprecationWarning)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


class _ArgparseError(Exception):
    """Raised by _StrictArgumentParser.error so main() returns exit 1."""


class _StrictArgumentParser(argparse.ArgumentParser):
    """argparse exits 2 on a CLI parse error (bad/unknown flag, wrong type).
    Exit 2 is reserved for a capture-level unavailable result, so funnel every
    syntax error through a catchable exception and return hard-failure exit 1.
    """

    def error(self, message):
        self.print_usage(sys.stderr)
        raise _ArgparseError(message)


# Entities runnable from this script. Kept as constants so we can wire
# the same names into Airflow without round-tripping through magic strings.
ENTITY_SCHEDULE = "schedule"
ENTITY_LEAGUE_TABLE = "league_table"
ENTITY_PLAYER_RATINGS = "player_ratings"
ENTITY_SHOTMAP = "shotmap"
ENTITY_EVENT_PLAYER_STATS = "event_player_stats"
ENTITY_MATCH_STATS = "match_stats"
# #751 PR1 — consolidated per-match capture: one warmed browser session feeds
# both player_ratings and event_player_stats from the same /lineups (+/event).
ENTITY_MATCH_CAPTURE = "match_capture"
# #751 PR3 + PR3b — one warmed session writes both player_profile and exact
# target-season player_season_stats. Replaces the blocked tls passes.
ENTITY_PLAYER_CAPTURE = "player_capture"
# #1368 — the refresh lane's cheap seasonal renewal: the four normalized
# season-field endpoints on their own admission-day freshness key.
ENTITY_SEASON_FIELDS = "season_fields"
_MATCH_CAPTURE_STATUS_TABLE = "sofascore_match_capture_status"

VALID_ENTITIES = {
    ENTITY_SCHEDULE,
    ENTITY_LEAGUE_TABLE,
    ENTITY_PLAYER_RATINGS,
    ENTITY_SHOTMAP,
    ENTITY_EVENT_PLAYER_STATS,
    ENTITY_MATCH_STATS,
    ENTITY_MATCH_CAPTURE,
    ENTITY_PLAYER_CAPTURE,
    ENTITY_SEASON_FIELDS,
}

# Keep the stable marker/exit code for writer DQ or replace-guard refusals. All
# live SofaScore paths now publish natural-keyed deltas through Iceberg MERGE;
# ``--force-replace`` means re-capture source endpoints, not rewrite a partition.
REPLACE_GUARD_MARKER = "SOFASCORE_REPLACE_GUARD"


def _paid_capture_blocker(capture_runtime) -> str:
    """Explain why starting a paid browser would be unsafe for this runtime."""
    if capture_runtime.engine.budget is None:
        return (
            capture_runtime.budget_error
            or "verified SofaScore provider-byte canary is unavailable"
        )
    return (
        "warmed Camoufox provider-meter token is not wired to the filtering "
        "proxy for every browser byte"
    )


def _season_freshness_key(
    capture_runtime,
    *,
    force_replace: bool,
    offline_replay: bool,
) -> str:
    key = os.environ.get(
        "SOFASCORE_SEASON_FRESHNESS_KEY", ""
    ).strip() or "day-" + datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if force_replace and not offline_replay:
        return f"repair-{capture_runtime.engine.run_id}"
    return key


def _season_fields_freshness_key(capture_runtime, *, force_replace: bool) -> str:
    """#1368: the plan-less fallback mirrors the preparation's admission-day
    key (a signed plan always overrides it via ``_planned_freshness_key``)."""

    key = os.environ.get(
        "SOFASCORE_SEASON_FIELDS_FRESHNESS_KEY", ""
    ).strip() or "season-fields-" + datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if force_replace:
        return f"repair-{capture_runtime.engine.run_id}"
    return key


def _planned_freshness_key(workload_plan, scope: str, fallback: str) -> str:
    """Use the HMAC-covered snapshot whenever a signed phase plan exists."""

    if workload_plan is None:
        return str(fallback)
    return workload_plan.freshness_key(scope)


def _season_max_pages() -> int:
    value = int(os.environ.get("SOFASCORE_SEASON_MAX_PAGES", "50"))
    if value < 1:
        raise ValueError("SOFASCORE_SEASON_MAX_PAGES must be a positive integer")
    return value


def _trino_connect():
    """Open a Trino dbapi connection from env. Returns None on import error."""
    try:
        import trino
        import trino.auth as trino_auth

        from scrapers.sofascore import trino_accounting
    except ImportError as e:
        logger.error("trino client unavailable: %s", e)
        return None

    user = os.environ.get("TRINO_USER", "airflow")
    password = os.environ.get("TRINO_PASSWORD")
    if password:
        return trino_accounting.counted_connection(trino.dbapi.connect(
            host=os.environ.get("TRINO_HOST", "trino"),
            port=int(os.environ.get("TRINO_PORT", 8443)),
            user=user,
            catalog="iceberg",
            http_scheme="https",
            auth=trino_auth.BasicAuthentication(user, password),
            verify=False,
        ))
    return trino_accounting.counted_connection(trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", 8080)),
        user=user,
        catalog="iceberg",
    ))


def _resolve_match_ids_from_bronze(
    league: str,
    season: str,
    limit: Optional[int],
    source_season_id: int | None = None,
) -> List[str]:
    """Pull finished match ids straight from ``bronze.sofascore_schedule``.

    Avoids re-hitting SofaScore for the schedule when we already have a
    fresh copy in the lakehouse. Returns ``[]`` only when the table is missing
    or the partition is genuinely empty. Operational storage errors are raised
    so they cannot trigger a paid source rediscovery/full-season capture.
    """
    from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

    if use_pyiceberg_bronze_writer():
        from scrapers.sofascore.iceberg_reads import read_finished_schedule_matches

        try:
            ids, _ = read_finished_schedule_matches(
                league,
                season,
                source_season_id=source_season_id,
                limit=limit,
            )
            return ids
        except Exception as e:
            raise RuntimeError(f"schedule match-id probe failed: {e}") from e

    conn = _trino_connect()
    if conn is None:
        raise RuntimeError("Trino unavailable during schedule match-id probe")
    cur = None
    try:
        cur = conn.cursor()
        # Canonical post-#840 Bronze schema. A live event already has a score, so
        # completion MUST use SofaScore's status instead of score presence.
        # Referencing old+new names in COALESCE was not a schema bridge: Trino
        # resolves every identifier first and failed when either column was absent.
        sql = (
            "SELECT CAST(game_id AS varchar) AS gid "
            "FROM iceberg.bronze.sofascore_schedule "
            "WHERE league = ? AND CAST(season AS varchar) = ? "
            "  AND status_type = 'finished' "
            + (" AND CAST(season_id AS bigint) = ? " if source_season_id is not None else "")
            + "GROUP BY game_id ORDER BY max(start_timestamp) DESC"
        )
        if limit:
            # Trino dialect: LIMIT goes in SQL; bind params don't bind it.
            sql = sql + f" LIMIT {int(limit)}"
        params = (league, season) + (
            (int(source_season_id),) if source_season_id is not None else ()
        )
        cur.execute(sql, params)
        rows = cur.fetchall()
        return [r[0] for r in rows if r and r[0]]
    except Exception as e:
        message = str(e).upper()
        if any(
            marker in message
            for marker in ("TABLE_NOT_FOUND", "TABLE NOT FOUND", "DOES NOT EXIST")
        ):
            logger.info("bronze.sofascore_schedule does not exist yet.")
            return []
        raise RuntimeError(f"schedule match-id probe failed: {e}") from e
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


def _schedule_is_pending(league: str, season: str) -> bool:
    """Prove a season is waiting for its first matchday, not silently broken.

    ``_resolve_match_ids_from_bronze`` filters on ``status_type = 'finished'``,
    so it returns ``[]`` both for a league whose season has not kicked off yet
    and for one whose schedule is missing entirely. The first is the calendar
    and must resolve to a quiet zero; the second has to keep failing closed,
    because capturing without the common raw manifest means paid standalone
    rediscovery. Operational storage errors are raised for the same reason.

    Presence alone would not be proof: a frozen schedule, a ``status_type``
    that drifts to NULL, or a dead source season would all keep rows around
    while real matches go uncaptured. So the answer is positive only when the
    partition also holds no match whose kickoff is long past while it still
    claims to be upcoming.
    """
    from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

    if use_pyiceberg_bronze_writer():
        from scrapers.sofascore.iceberg_reads import read_schedule_is_pending

        try:
            return read_schedule_is_pending(league, season)
        except Exception as e:
            raise RuntimeError(f"schedule presence probe failed: {e}") from e

    conn = _trino_connect()
    if conn is None:
        raise RuntimeError("Trino unavailable during schedule presence probe")
    cur = None
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT count(*), "
            # bronze stores the kickoff as epoch seconds in a ``double``, the
            # way the source ships it, so the comparison has to convert before
            # it compares -- Trino rejects ``double < timestamp`` outright and
            # the raised error would be swallowed into "refusing as before",
            # putting every unstarted league back where #1109 found it.
            # A missing kickoff counts as overdue for the same reason the whole
            # probe exists: only evidence may buy a quiet zero, and a NULL is
            # the absence of it (comparisons against NULL would abstain).
            "count_if((start_timestamp IS NULL "
            "          OR from_unixtime(start_timestamp) "
            "             < current_timestamp - interval '6' hour) "
            "         AND coalesce(status_type, 'unknown') "
            "             NOT IN ('finished', 'postponed', 'canceled')) "
            "FROM iceberg.bronze.sofascore_schedule "
            "WHERE league = ? AND CAST(season AS varchar) = ?",
            (league, season),
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return False
        return not row[1]
    except Exception as e:
        message = str(e).upper()
        if any(
            marker in message
            for marker in ("TABLE_NOT_FOUND", "TABLE NOT FOUND", "DOES NOT EXIST")
        ):
            logger.info("bronze.sofascore_schedule does not exist yet.")
            return False
        raise RuntimeError(f"schedule presence probe failed: {e}") from e
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


# A capture/player phase that resolved nothing because the source has not
# played anything yet stamps this reason. dag_ingest_sofascore exempts it from
# the endpoint-completeness barrier: the engine never ran, so there is no
# completeness to claim either way (#1109).
UNSTARTED_SEASON_REASON = "season_has_no_finished_matches"


def _season_is_unstarted(league: str, season, season_short: str) -> bool:
    """Decide whether an empty result is the calendar speaking (#1109).

    Probes the canonical partition and, when the season has a legacy alias,
    that one too. The probe only ever *permits* a quiet zero, so an
    unanswerable probe returns ``False``: a storage hiccup must never be read
    as "the season has not started".
    """
    try:
        if _schedule_is_pending(league, season_short):
            return True
        alias = _compatible_legacy_season_alias(league, season, season_short)
        return bool(alias and _schedule_is_pending(league, alias))
    except Exception as probe_error:
        logger.warning(
            "schedule presence probe failed, refusing as before: %s",
            probe_error,
        )
        return False


def _compatible_legacy_season_alias(
    league: str,
    season,
    season_short: str,
) -> Optional[str]:
    """Return a raw legacy partition only when it means the same season.

    Integer ``2023`` canonically means 23/24 and its old raw partition ``2023``
    is a safe alias. Integer ``2021`` canonically means 21/22, but string
    ``"2021"`` is the valid short token for 20/21, so probing it would mix two
    seasons and relabel old matches. Single-year tournaments remain literal.
    """
    from scrapers.sofascore.scraper import _season_label

    raw = str(season)
    if raw == season_short:
        return None
    if _season_label(league, raw) == season_short:
        return raw
    return None


def _source_context(league: str, season, canonical_season: str) -> tuple[int, int]:
    """Resolve registry-owned source IDs; never discover metadata via proxy."""
    from scrapers.sofascore.catalog import CatalogError, SofaScoreCatalog

    catalog = SofaScoreCatalog.load()
    tournament = catalog.competition(league)
    if not tournament.capture_allowed:
        raise CatalogError(f"{league} is not capture-eligible")
    source_season = None
    for token in (canonical_season, season):
        source_season = catalog.resolve_source_season(
            tournament.unique_tournament_id, token
        )
        if source_season is not None:
            break
    if source_season is None:
        raise CatalogError(
            f"{league} season {canonical_season!r} has no discovered SofaScore id"
        )
    return tournament.unique_tournament_id, source_season.season_id


def _tournament_canonical_url(league: str, source_tournament_id: int | str) -> str:
    """Resolve the stable class warm anchor from reviewed registry metadata."""

    from scrapers.sofascore.catalog import SofaScoreCatalog
    from scrapers.sofascore.workload_plan import tournament_canonical_url

    tournament = SofaScoreCatalog.load().competition(league)
    if str(tournament.unique_tournament_id) != str(source_tournament_id):
        raise RuntimeError("registry tournament id changed inside one capture task")
    return tournament_canonical_url(tournament.slug, source_tournament_id)


def _complete_manifest_records_for_projection(
    manifest_store,
    endpoint_specs,
    pipeline_results,
    *,
    endpoints=("event", "lineups", "statistics", "shotmap", "incidents"),
):
    """Load every long endpoint state for each touched event.

    Endpoint resume returns only newly processed endpoints. Projecting that
    subset would overwrite the compatibility row with ``missing`` for endpoints
    that were already terminal, regressing ``capture_complete`` to false.
    """
    from scrapers.sofascore.pipeline import materialized_terminal_manifest

    target_ids = sorted({result.manifest.key.target_id for result in pipeline_results})
    current = {
        result.manifest.key: materialized_terminal_manifest(result.manifest)
        for result in pipeline_results
    }
    records = []
    missing = []
    for target_id in target_ids:
        for endpoint in endpoints:
            spec = endpoint_specs.get((target_id, endpoint))
            if spec is None:
                missing.append((target_id, endpoint, "spec"))
                continue
            record = current.get(spec.key) or manifest_store.get(spec.key)
            if record is None:
                missing.append((target_id, endpoint, "manifest"))
                continue
            records.append(record)
    if missing:
        raise RuntimeError(
            "compatibility projection lacks canonical endpoint states: " + repr(missing)
        )
    return records


def _published_status_ids(league: str, season_short: str, match_ids) -> set:
    """Those of ``match_ids`` whose compatibility status row is complete in Bronze."""
    from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

    if use_pyiceberg_bronze_writer():
        from scrapers.sofascore.iceberg_reads import read_published_capture_status_ids

        return read_published_capture_status_ids(league, season_short, match_ids)

    conn = _trino_connect()
    if conn is None:
        raise RuntimeError("Trino unavailable during capture-status probe")
    cur = None
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT CAST(match_id AS varchar) "
            f"FROM iceberg.bronze.{_MATCH_CAPTURE_STATUS_TABLE} "
            "WHERE league = ? AND CAST(season AS varchar) = ? "
            "AND capture_complete = true",
            (league, season_short),
        )
        published = {row[0] for row in cur.fetchall() if row and row[0]}
        return {str(match_id) for match_id in match_ids} & published
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


def _repair_terminal_capture_status(
    capture_runtime, endpoint_specs, skipped_ids, results, *, league, season, season_short,
):
    """Publish the lost status row of a terminal match the source never served (#1957).

    Endpoint resume skips a match whose five endpoints are terminal, so a
    status commit lost after the manifest closed was never retried and the
    history inventory replanned the season forever. The row is projected from
    the stored manifest with zero source traffic.
    """
    skipped = {str(match_id) for match_id in skipped_ids}
    missing = sorted(skipped - _published_status_ids(league, season_short, skipped), key=int)
    if not missing:
        return
    from scrapers.sofascore import SofaScoreScraper
    from scrapers.sofascore.adapters import project_legacy_match_status
    from scrapers.sofascore.writer_lock import scoped_bronze_writer_lock

    endpoints = ("event", "lineups", "statistics", "shotmap", "incidents")
    records = [
        capture_runtime.manifest_store.get(endpoint_specs[(match_id, endpoint)].key)
        for match_id in missing
        for endpoint in endpoints
    ]
    rows = [
        row
        for row in project_legacy_match_status(
            [record for record in records if record is not None],
            league=league, season=season_short, endpoints=endpoints,
        )
        # Only a match without payload rows: its status is the whole
        # publication. A served match that lost status may have lost its
        # normalized rows too and must not be declared published here.
        if row["capture_complete"]
        and all(row[f"{endpoint}_status"] == "not_available" for endpoint in endpoints)
    ]
    if not rows:
        return
    import pandas as pd

    with SofaScoreScraper(leagues=[league], seasons=[season]) as scraper:
        frame = scraper._add_metadata(pd.DataFrame(rows), "match_capture_status")
        with scoped_bronze_writer_lock("matches"):
            path = _save_publication(scraper, results,
                df=frame,
                table_name=_MATCH_CAPTURE_STATUS_TABLE,
                partition_cols=["league", "season"],
                natural_keys=["league", "season", "match_id"],
            )
    results["tables"].append(path)
    results["capture_status_rows"] += len(rows)
    results["capture_status_repaired"] = len(rows)
    logger.warning(
        "Repaired %d lost capture-status rows of terminal matches: %s",
        len(rows), [row["match_id"] for row in rows],
    )


def _incomplete_endpoint_summary(status_rows, *, limit: int = 20) -> str:
    """Name why a capture is nonterminal: how many matches and which states."""
    incomplete = [row for row in status_rows if not bool(row.get("capture_complete"))]
    states = Counter()
    for row in incomplete:
        for column, value in row.items():
            if not column.endswith("_status"):
                continue
            if value in {"success", "not_available"}:
                continue
            states[f"{column[: -len('_status')]}={value}"] += 1
    named = ", ".join(
        f"{state} x{count}" for state, count in states.most_common(limit)
    )
    return (
        f"{len(incomplete)} of {len(status_rows)} matches incomplete; "
        + (named or "no endpoint state named")
    )


def _merge_live_traffic(parts):
    """Combine exact disjoint allocation meters without losing request arrays."""

    if not parts:
        return None
    merged = {
        "provider_total_bytes": 0,
        "paid_proxy_bytes": 0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "navigations": 0,
        "request_count": 0,
        "endpoint_request_count": 0,
        "source_request_count": 0,
        "http_429": 0,
        "endpoint_provider_bytes": {},
        "endpoint_request_provider_bytes": {},
        "proxy_exit_hash": None,
        "lease_relaunches": 0,
    }
    for part in parts:
        for field in (
            "provider_total_bytes",
            "paid_proxy_bytes",
            "browser_sessions",
            "browser_navigations",
            "navigations",
            "request_count",
            "endpoint_request_count",
            "source_request_count",
            "lease_relaunches",
            "http_429",
        ):
            merged[field] += int(part.get(field, 0) or 0)
        for endpoint, value in (part.get("endpoint_provider_bytes") or {}).items():
            merged["endpoint_provider_bytes"][endpoint] = merged[
                "endpoint_provider_bytes"
            ].get(endpoint, 0) + int(value)
        for endpoint, values in (
            part.get("endpoint_request_provider_bytes") or {}
        ).items():
            merged["endpoint_request_provider_bytes"].setdefault(endpoint, []).extend(
                int(value) for value in values
            )
        merged["proxy_exit_hash"] = (
            part.get("proxy_exit_hash") or merged["proxy_exit_hash"]
        )
    merged["paid_proxy_mb"] = merged["paid_proxy_bytes"] / 1_048_576
    merged["endpoint_completeness"] = min(
        float(part.get("endpoint_completeness", 1.0)) for part in parts
    )
    return merged


def _logical_capture_traffic(engine, live_traffic=None):
    """Return one logical task snapshot with exact provider-lease evidence.

    ``engine.metrics`` owns logical counters, percentiles, cache/replay rates
    and throughput across every batch.  Per-lease reports are only merged for
    provider accounting that the engine independently records; summing batch
    percentiles/rates (or cumulative snapshots) is mathematically invalid.
    """

    traffic = engine.metrics.snapshot()
    traffic["browser_navigations"] = int(traffic.get("navigations", 0) or 0)
    if live_traffic is None:
        return traffic

    engine_paid = int(traffic.get("paid_proxy_bytes", 0) or 0)
    lease_paid = int(
        live_traffic.get(
            "paid_proxy_bytes",
            live_traffic.get("provider_total_bytes", 0),
        )
        or 0
    )
    if engine_paid != lease_paid:
        raise RuntimeError(
            "logical capture/provider lease byte totals disagree: "
            f"engine={engine_paid}, leases={lease_paid}"
        )
    for field in (
        "endpoint_provider_bytes",
        "endpoint_request_provider_bytes",
    ):
        engine_value = traffic.get(field) or {}
        lease_value = live_traffic.get(field) or {}
        if engine_value != lease_value:
            raise RuntimeError(f"logical capture/provider lease {field} disagree")

    for key, value in live_traffic.items():
        if key.startswith("provider_") or key in {
            "paid_proxy_bytes",
            "paid_proxy_mb",
            "endpoint_provider_bytes",
            "endpoint_request_provider_bytes",
            "proxy_exit_hash",
        }:
            traffic[key] = value
    return traffic


def _materialize_endpoint_results(
    scraper, results, *, league: str, season: str, held=frozenset()
):
    """Build every match DataFrame from the raw/replay engine datasets."""
    import pandas as pd

    from dags.utils.sofascore_dq import (
        RejectedRow,
        validate_event_participants,
        validate_lineup_semantics,
        validate_season_alignment,
        validate_table_rows,
    )
    from scrapers.sofascore.adapters import project_legacy_match_status
    from scrapers.sofascore.pipeline import materialized_terminal_manifest

    rows_by_dataset = {}
    for result in results:
        raw = result.raw
        for name, dataset in result.datasets.items():
            for row in dataset.rows:
                enriched = dict(row)
                enriched.update(
                    {
                        "source_tournament_id": result.manifest.key.source_tournament_id,
                        "source_season_id": result.manifest.key.source_season_id,
                        "raw_content_hash": (
                            raw.content_hash
                            if raw
                            else result.manifest.raw_content_hash
                        ),
                        "raw_blob_key": (
                            raw.blob_key if raw else result.manifest.raw_blob_key
                        ),
                    }
                )
                rows_by_dataset.setdefault(name, []).append(enriched)

    # The lineups payload supplies player stats while the event payload supplies
    # team identities. Join them in memory without another source request.
    participant_lookup = {
        (str(row.get("match_id")), row.get("team_side")): row
        for row in rows_by_dataset.get("event_participants", [])
    }
    for row in rows_by_dataset.get("event_player_stats", []):
        side = "home" if row.get("is_home") is True else "away"
        participant = participant_lookup.get((str(row.get("match_id")), side), {})
        row["team_id"] = row.get("team_id") or participant.get("team_id")
        row["team_name"] = row.get("team_name") or participant.get("name")

    entity_types = {
        "player_ratings": "player_ratings",
        "lineups": "lineups",
        "event_player_stats": "event_player_stats",
        "match_stats": "match_stats",
        "event_shotmap": "event_shotmap",
        "venue": "venue",
        "events": "events",
        "event_participants": "event_participants",
        "incidents": "incidents",
    }
    frames = {}
    for name, entity_type in entity_types.items():
        rows = rows_by_dataset.get(name, [])
        frame = pd.DataFrame(rows)
        if not frame.empty:
            frame["league"] = league
            frame["season"] = season
            frame = scraper._add_metadata(frame, entity_type)
        frames[name] = frame

    status_rows = project_legacy_match_status(
        [materialized_terminal_manifest(result.manifest) for result in results],
        league=league,
        season=season,
        endpoints=("event", "lineups", "statistics", "shotmap", "incidents"),
    )
    status = pd.DataFrame(status_rows)
    frames["capture_status"] = (
        scraper._add_metadata(status, "match_capture_status")
        if not status.empty
        else status
    )

    dq_tables = {
        "events": "bronze.sofascore_events",
        "event_participants": "bronze.sofascore_event_participants",
        "lineups": "bronze.sofascore_lineups",
        "incidents": "bronze.sofascore_incidents",
    }
    # #1352: a row-level violation refuses that row, not the whole batch.
    rejected_rows = []
    # Every row of a table refused on its own merits (not emptied by dropping
    # a rejected match): the caller decides whether that is a parser/contract
    # defect (fresh data -> red) or a quarantine replay (journal).
    all_rejected = None
    for dataset, table in dq_tables.items():
        frame = frames[dataset]
        if not frame.empty:
            records = frame.to_dict("records")
            report = validate_table_rows(table, records)
            _, rejected = report.partition(records, allow_all_rejected=True)
            if rejected and len(rejected) == len(records) and all_rejected is None:
                all_rejected = (
                    f"all {len(records)} rows of {table} rejected: "
                    f"{rejected[0].code}"
                )
            if rejected:
                rejected_rows.extend(rejected)
                keep = [
                    position
                    for position in range(len(frame))
                    if position not in report.rejected_indices
                ]
                frames[dataset] = frame.iloc[keep]
    # #1751: a source payload the schema validator refused (e.g. an event
    # without ``season``) holds its match like a rejected row instead of
    # failing the scope; the record stays ``schema_error`` and replays from raw.
    refused = _schema_error_rows(results, league=league, season=season)
    rejected_rows.extend(refused)
    refused_ids = {str(row.row["match_id"]) for row in refused}
    if (
        refused_ids
        and all_rejected is None
        and {str(r.manifest.key.target_id) for r in results} <= refused_ids
    ):
        # Every match of the pass refused: a source contract change, red once
        # (then a quarantine replay), never a green pass with no data.
        all_rejected = f"all {len(refused_ids)} matches refused: schema_error"
    # A match that lost a row (other than a later duplicate) is incomplete:
    # drop it from every frame so no half-written match reaches Bronze. Its
    # manifest stays nonterminal and replays from raw with zero traffic.
    rejected_match_ids = frozenset(
        str(rejected.row.get("match_id"))
        for rejected in rejected_rows
        if rejected.code != "duplicate_natural_key"
        and rejected.row.get("match_id") not in (None, "")
    )
    if rejected_match_ids:
        for name, frame in frames.items():
            if name == "capture_status" or frame.empty:
                continue
            column = "match_id" if "match_id" in frame.columns else "game_id"
            if column in frame.columns:
                frames[name] = frame[
                    ~frame[column].astype(str).isin(rejected_match_ids)
                ]
    if not frames["lineups"].empty:
        validate_lineup_semantics(frames["lineups"].to_dict("records")).require()
    if not frames["event_participants"].empty:
        validate_event_participants(
            frames["event_participants"].to_dict("records")
        ).require()
    source_season_ids = {
        str(result.manifest.key.source_season_id) for result in results
    }
    if len(source_season_ids) != 1:
        raise ValueError(
            "match materialization received mixed SofaScore seasons: "
            + repr(sorted(source_season_ids))
        )
    expected_source_season_id = next(iter(source_season_ids))
    source_tournament_ids = {
        str(result.manifest.key.source_tournament_id) for result in results
    }
    # #1778: a match SofaScore moved to another season after its schedule row
    # was written is held like a rejected row, not a failure of the season.
    # Only an event that carries its own, different season while the rest of
    # the pass matches (or a replay of such a hold) counts as moved; a wrong
    # season for the whole pass or missing lineage still fails strictly below.
    # #1962: an event whose own payload names another tournament was moved by
    # the source (zones merged into one tournament) even when the whole pass
    # moved; the same tournament in another season stays a strict red.
    events = frames["events"]
    missing_season = []
    moved = []
    if not events.empty:
        column = "match_id" if "match_id" in events.columns else "game_id"
        records = events.to_dict("records")
        aligned_records = []
        for row in records:
            for field in ("season_id", "sofascore_season_id"):
                val = row.get(field)
                if isinstance(val, float) and not pd.isna(val) and val.is_integer():
                    row[field] = int(val)
            has_payload_season = any(
                row.get(field) not in (None, "") and not pd.isna(row.get(field))
                for field in ("season_id", "sofascore_season_id")
            )
            if not has_payload_season and column in row:
                missing_season.append(
                    RejectedRow(
                        row={**row, "match_id": row[column]},
                        table=dq_tables["events"],
                        code="season_missing",
                        message="event payload has no season.id",
                        natural_key=f"{expected_source_season_id}|{row[column]}",
                    )
                )
            else:
                aligned_records.append(row)
        if missing_season and not aligned_records and all_rejected is None:
            all_rejected = f"all {len(missing_season)} rows of {dq_tables['events']} rejected: season_missing"
        if aligned_records:
            report = validate_season_alignment(
                aligned_records,
                expected_source_season_id=expected_source_season_id,
                expected_canonical_season=season,
            )
            aligned = len(report.rejected_indices) < len(aligned_records)
            for index, reasons in report.rejected_indices.items():
                row = aligned_records[index]
                other_tournament = _other_payload_tournament(row, source_tournament_ids)
                if column in row and any(
                    row.get(field) not in (None, "")
                    for field in ("season_id", "sofascore_season_id", "source_season_id")
                ) and (aligned or str(row[column]) in held or other_tournament):
                    message = reasons[0].message
                    if other_tournament:
                        message = f"moved to tournament {other_tournament}: {message}"
                    moved.append(
                        RejectedRow(
                            row={**row, "match_id": row[column]},
                            table=dq_tables["events"],
                            code="season_mismatch",
                            message=message,
                            natural_key=f"{expected_source_season_id}|{row[column]}",
                        )
                    )
    missing_or_moved = missing_season + moved
    moved_ids = frozenset(str(rejected.row["match_id"]) for rejected in missing_or_moved)
    if moved_ids:
        rejected_rows.extend(missing_or_moved)
        rejected_match_ids = rejected_match_ids | moved_ids
        for name, frame in frames.items():
            if name == "capture_status" or frame.empty:
                continue
            column = "match_id" if "match_id" in frame.columns else "game_id"
            if column in frame.columns:
                frames[name] = frame[~frame[column].astype(str).isin(moved_ids)]
    if not frames["events"].empty:
        events_df = frames["events"].copy()
        for field in ("season_id", "sofascore_season_id"):
            if field in events_df.columns and pd.api.types.is_float_dtype(events_df[field]):
                events_df[field] = events_df[field].map(
                    lambda v: int(v) if isinstance(v, float) and not pd.isna(v) and v.is_integer() else v
                )
        frames["events"] = events_df
    for name, frame in frames.items():
        if name == "capture_status" or frame.empty:
            continue
        validate_season_alignment(
            frame.to_dict("records"),
            expected_source_season_id=expected_source_season_id,
            expected_canonical_season=season,
        ).require()
    frames["rejected_rows"] = rejected_rows
    frames["rejected_match_ids"] = rejected_match_ids
    frames["all_rejected"] = all_rejected
    return frames


def _other_payload_tournament(row, source_tournament_ids) -> str:
    """The tournament an event payload names instead of the scope's (#1962)."""
    import pandas as pd

    payload_tournaments = set()
    for field in ("tournament_unique_tournament_id", "unique_tournament_id"):
        value = row.get(field)
        if value is None or pd.isna(value) or value == "":
            continue
        # A frame column with a gap turns ids into floats (32089.0).
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        payload_tournaments.add(str(value))
    if payload_tournaments and payload_tournaments.isdisjoint(source_tournament_ids):
        return ",".join(sorted(payload_tournaments))
    return ""


_ROW_REJECTED_ERROR = "RowRejected"

_ENDPOINT_TABLES = {
    "event": "bronze.sofascore_events",
    "lineups": "bronze.sofascore_lineups",
    "statistics": "bronze.sofascore_match_stats",
    "shotmap": "bronze.sofascore_event_shotmap",
    "incidents": "bronze.sofascore_incidents",
}


def _schema_error_rows(results, *, league: str, season: str):
    """Journal match endpoints the schema validator refused (#1751)."""
    from dags.utils.sofascore_dq import RejectedRow
    from scrapers.sofascore.manifest import ManifestStatus

    rows = []
    for result in results:
        manifest = result.manifest
        if (
            manifest.status != ManifestStatus.SCHEMA_ERROR
            or manifest.error_type == _ROW_REJECTED_ERROR
        ):
            continue
        key = manifest.key
        rows.append(
            RejectedRow(
                row={
                    "match_id": key.target_id,
                    "endpoint": key.endpoint,
                    "source_tournament_id": key.source_tournament_id,
                    "source_season_id": key.source_season_id,
                    "freshness_key": key.freshness_key,
                    "error_type": manifest.error_type,
                    "raw_blob_key": manifest.raw_blob_key,
                },
                table=_ENDPOINT_TABLES.get(
                    key.endpoint, f"bronze.sofascore_{key.endpoint}"
                ),
                code="schema_error",
                message=str(manifest.error_message or manifest.error_type or ""),
                natural_key=f"{league}|{season}|{key.target_id}|{key.endpoint}",
            )
        )
    return rows


def _held_before(record) -> bool:
    if record is None:
        return False
    return record.error_type == _ROW_REJECTED_ERROR or (
        record.status.value == "schema_error"
    )


def _journaled_result(result, rejected_match_ids) -> bool:
    """A result held back by a rejected row or a refused payload (#1352/#1751)."""
    manifest = result.manifest
    return manifest.error_type == _ROW_REJECTED_ERROR or (
        manifest.status.value == "schema_error"
        and manifest.key.target_id in rejected_match_ids
    )


def _hold_rejected_matches(pipeline_results, rejected_match_ids, rejected_rows):
    """Keep a match with a rejected row out of the success finalize (#1352).

    Its deferred endpoint records become ``schema_error``: nonterminal, so the
    next pass replays them from raw with zero source traffic, and never
    ``success`` for rows that were not written.
    """
    from dataclasses import replace

    from scrapers.sofascore.manifest import ManifestStatus, utc_now_iso
    from scrapers.sofascore.pipeline import materialized_terminal_manifest

    reasons = {}
    for rejected in rejected_rows:
        match_id = str(rejected.row.get("match_id"))
        reasons.setdefault(match_id, f"{rejected.table}: {rejected.code}")
    held = []
    kept = []
    for result in pipeline_results:
        manifest = result.manifest
        if (
            manifest.key.target_id in rejected_match_ids
            and materialized_terminal_manifest(manifest) is not manifest
        ):
            manifest = replace(
                manifest,
                status=ManifestStatus.SCHEMA_ERROR,
                error_type=_ROW_REJECTED_ERROR,
                error_message="row rejected before Bronze MERGE: "
                + reasons.get(manifest.key.target_id, "unknown"),
                updated_at=utc_now_iso(),
            )
            held.append(manifest)
            result = replace(result, manifest=manifest)
        kept.append(result)
    return kept, held


def _verified_merged_player_redirect_ids(
    capture_runtime,
    replayed,
    *,
    max_duplicates_per_canonical: int = 2,
) -> set[str]:
    """Return target player IDs whose HTTP 200 profile redirected to a distinct canonical ID."""
    from collections import Counter

    from scrapers.sofascore.manifest import ManifestStatus

    redirects: dict[str, str] = {}
    for result in replayed:
        manifest = getattr(result, "manifest", None)
        key = getattr(manifest, "key", None) if manifest is not None else None
        if key is None:
            continue
        raw_blob_key = getattr(manifest, "raw_blob_key", None)
        if (
            getattr(key, "endpoint", None) != "player_profile"
            or getattr(manifest, "status", None) != ManifestStatus.SCHEMA_ERROR
            or getattr(manifest, "http_status", None) != 200
            or not raw_blob_key
        ):
            continue
        try:
            payload = capture_runtime.raw_store.load_blob_json(raw_blob_key)
        except Exception:
            continue
        if not isinstance(payload, dict):
            continue
        player = payload.get("player")
        if not isinstance(player, dict):
            continue
        returned_raw = player.get("id")
        if isinstance(returned_raw, bool):
            continue
        if isinstance(returned_raw, int):
            if returned_raw <= 0:
                continue
            returned_id = str(returned_raw)
        elif (
            isinstance(returned_raw, str)
            and returned_raw.isdigit()
            and int(returned_raw) > 0
        ):
            returned_id = returned_raw
        else:
            continue
        name = player.get("name")
        if (
            not isinstance(name, str)
            or not name.strip()
            or returned_id == str(key.target_id)
        ):
            continue
        redirects[str(key.target_id)] = returned_id

    if not redirects:
        return set()
    counts = Counter(redirects.values())
    return {
        target_id
        for target_id, canonical_id in redirects.items()
        if counts[canonical_id] <= max_duplicates_per_canonical
    }


def _verified_deleted_player_404_ids(replayed) -> set[str]:
    """Return player IDs whose closed-season profile returned raw-backed HTTP 404."""
    from scrapers.sofascore.manifest import ManifestStatus

    deleted: set[str] = set()
    for result in replayed:
        manifest = getattr(result, "manifest", None)
        key = getattr(manifest, "key", None) if manifest is not None else None
        if (
            key is None
            or getattr(key, "endpoint", None) != "player_profile"
            or getattr(manifest, "status", None) != ManifestStatus.NOT_SUPPORTED
            or getattr(manifest, "http_status", None) != 404
            or not str(getattr(manifest, "raw_blob_key", "") or "").strip()
        ):
            continue
        deleted.add(str(key.target_id))
    return deleted


def _hold_rejected_players(replayed, mismatched, *, league: str, season: str):
    """Journal schema_error / mismatched player records (#1352).

    Returns the results to finalize (mismatched ones turned ``schema_error`` so
    they never finalize as ``success``), the records to upsert, and the
    rejected rows for ``bronze.sofascore_rejected_rows``.
    """
    from dataclasses import replace

    from dags.utils.sofascore_dq import RejectedRow
    from scrapers.sofascore.manifest import ManifestStatus, utc_now_iso

    tables = {
        "player_profile": "bronze.sofascore_player_profile",
        "player_season_statistics": "bronze.sofascore_player_season_stats",
    }
    messages = {id(result): message for result, message in mismatched}
    kept = []
    held = []
    rejected_rows = []
    for result in replayed:
        manifest = result.manifest
        message = messages.get(id(result))
        if message is not None:
            manifest = replace(
                manifest,
                status=ManifestStatus.SCHEMA_ERROR,
                error_type=_ROW_REJECTED_ERROR,
                error_message=message,
                updated_at=utc_now_iso(),
            )
            held.append(manifest)
            result = replace(result, manifest=manifest)
        if manifest.status == ManifestStatus.SCHEMA_ERROR:
            key = manifest.key
            rejected_rows.append(
                RejectedRow(
                    row={
                        "player_id": key.target_id,
                        "endpoint": key.endpoint,
                        "source_tournament_id": key.source_tournament_id,
                        "source_season_id": key.source_season_id,
                        "freshness_key": key.freshness_key,
                        "error_type": manifest.error_type,
                        "raw_blob_key": manifest.raw_blob_key,
                    },
                    table=tables.get(key.endpoint, f"bronze.sofascore_{key.endpoint}"),
                    code="schema_error",
                    message=str(manifest.error_message or manifest.error_type or ""),
                    natural_key=f"{league}|{season}|{key.target_id}",
                )
            )
        kept.append(result)
    return kept, held, rejected_rows


def _player_retryable_remaining(manifest_store, specs, nonterminal):
    """Drop journaled ``schema_error`` endpoints from a nonterminal plan."""
    from scrapers.sofascore.manifest import ManifestStatus

    by_key = {(spec.key.target_id, spec.key.endpoint): spec for spec in specs}
    remaining = {}
    for target, endpoints in nonterminal.items():
        for endpoint in endpoints:
            spec = by_key.get((target, endpoint))
            record = manifest_store.get(spec.key) if spec is not None else None
            if record is not None and record.status == ManifestStatus.SCHEMA_ERROR:
                continue
            remaining.setdefault(target, []).append(endpoint)
    return {target: tuple(names) for target, names in remaining.items()}


def _endpoint_closure(planned: int, rejected: int) -> dict:
    """Honest completeness (#1352): journaled rejects are not terminal.

    ``endpoint_completeness`` = terminal / planned; a consumer that accepts a
    phase with rejects checks ``terminal + rejected == planned`` instead.
    """
    terminal = planned - rejected
    return {
        "planned_endpoints": planned,
        "terminal_endpoints": terminal,
        "rejected_endpoints": rejected,
        "endpoint_completeness": terminal / planned if planned > 0 else 1.0,
    }


def _can_defer_optional_season_referees(
    *,
    season_fields: bool,
    offline_replay: bool,
    force_replace: bool,
    workload_plan,
    plan,
) -> bool:
    """True only when a retry lacks solely newly-discovered optional referee_profiles."""
    return (
        not season_fields
        and not offline_replay
        and not force_replace
        and workload_plan is not None
        and bool(getattr(plan, "schedule_chain_complete", False))
        and bool(plan.match_phase_ready)
        and bool(plan.missing_raw_keys)
        and all(
            getattr(key, "endpoint", None) == "referee_profile"
            for key in plan.missing_raw_keys
        )
    )


def _finalize_deferred_season_referees(
    *,
    plan,
    capture_runtime,
    results: dict,
    source_tournament_id: int,
    source_season_id: int,
    canonical_season: str,
    output_path: str | None,
    deferred_status: str,
    error_type: str,
    error_message: str,
) -> int:
    from types import SimpleNamespace

    deferred_keys = tuple(dict.fromkeys(plan.missing_raw_keys))
    deferred_set = set(deferred_keys)
    committed_subset = SimpleNamespace(
        specs=tuple(spec for spec in plan.specs if spec.key not in deferred_set),
        pending_keys=tuple(
            key for key in plan.pending_keys if key not in deferred_set
        ),
    )
    closure, optional_errors = _season_committed_closure(
        committed_subset,
        (),
        capture_runtime.manifest_store,
    )
    for key in deferred_keys:
        optional_errors.append(
            {
                "key": key.stable_id(),
                "status": deferred_status,
                "error_type": error_type,
                "error_message": error_message,
            }
        )
    if getattr(plan, "finished_event_ids", None) is not None:
        results["schedule_inventory"] = {
            "verified": True,
            "tournament_id": source_tournament_id,
            "source_season_id": source_season_id,
            "canonical_season": canonical_season,
            "finished_matches": len(plan.finished_event_ids),
            "schedule_events": len(plan.schedule_event_ids),
        }
    results["manifest_committed"] = True
    results["pending_endpoints"] = len(
        dict.fromkeys(committed_subset.pending_keys)
    )
    results["match_phase_ready"] = True
    results["full_complete"] = False
    results.update(closure)
    results["optional_endpoint_errors"] = optional_errors
    results["traffic"] = {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "request_count": 0,
        "cache_hit_rate": 1.0,
        "endpoint_completeness": closure["endpoint_completeness"],
    }
    _record_player_universe_gaps(results, plan)
    _write_results(output_path, results)
    return 0


def _is_completed_season_allocation_rejection(
    exc: BaseException,
    allocation_id: str,
) -> bool:
    """True only when the gateway rejected a retry of THIS already-completed
    signed season allocation (HTTP 409 DuplicateAllocation)."""
    from scrapers.sofascore.lease_client import SofascoreLeaseRejected

    if not isinstance(exc, SofascoreLeaseRejected):
        return False
    if getattr(exc, "status_code", None) != 409:
        return False
    return (
        bool(allocation_id)
        and f"allocation {allocation_id!r} is already complete" in str(exc)
    )


def _season_committed_closure(
    committed,
    replayed,
    manifest_store,
) -> tuple[dict, list[dict]]:
    """Build post-finalize season endpoint closure and optional referee errors.

    Uses the post-finalize ``committed`` plan so ``planned_endpoints``,
    ``terminal_endpoints``, ``rejected_endpoints`` and ``optional_endpoint_errors``
    reflect committed manifest states instead of stale pre-finalize
    ``DeferredMaterialization`` snapshots.  Only an optional ``referee_profile``
    explicitly rejected with ``SCHEMA_ERROR`` (``SchemaValidationError`` or
    ``RawPayloadSchemaError``, #1816) counts in ``rejected_endpoints``; any
    transport/retryable pending referee remains unaccounted for DQ.
    """
    from scrapers.sofascore.manifest import ManifestStatus

    planned = len(committed.specs)
    pending_keys = tuple(dict.fromkeys(committed.pending_keys))
    terminal = max(0, planned - len(pending_keys))
    manifest_get = getattr(manifest_store, "get", None)
    replayed_by_key = {
        result.manifest.key: result.manifest
        for result in replayed
        if getattr(result, "manifest", None) is not None
    }
    rejected = 0
    optional_errors: list[dict] = []
    for key in pending_keys:
        record = (
            manifest_get(key)
            if callable(manifest_get)
            else replayed_by_key.get(key)
        )
        if getattr(key, "endpoint", None) == "referee_profile" and record is not None:
            if not getattr(record, "is_terminal", False):
                status = getattr(record, "status", None)
                status_val = status.value if hasattr(status, "value") else str(status)
                error_type = getattr(record, "error_type", None)
                optional_errors.append(
                    {
                        "key": key.stable_id(),
                        "status": status_val,
                        "error_type": error_type,
                        "error_message": getattr(record, "error_message", None),
                    }
                )
                if status == ManifestStatus.SCHEMA_ERROR and error_type in {
                    "SchemaValidationError",
                    "RawPayloadSchemaError",
                }:
                    rejected += 1
    closure = {
        "planned_endpoints": planned,
        "terminal_endpoints": terminal,
        "rejected_endpoints": rejected,
        "endpoint_completeness": (terminal / planned) if planned > 0 else 1.0,
    }
    return closure, optional_errors


_REJECTED_ROWS_TABLE = "sofascore_rejected_rows"
_REJECTED_ROWS_NATURAL_KEY = ["table_name", "natural_key", "run_id"]


def _sanitize_rejected_json_value(value):
    """Recursively replace non-finite floats and pandas/numpy NA with ``None``.

    ``bronze.sofascore_rejected_rows.row_json`` is parsed by Trino's strict
    RFC-8259 ``json_extract_scalar`` in Bronze DQ. Python's default
    ``json.dumps(..., allow_nan=True)`` emits bare ``NaN``/``Infinity`` tokens
    from pandas rows, which causes Trino to abort parsing and return ``NULL``
    for keys sorted alphabetically after the first missing field.
    """
    if value is None or isinstance(value, (bool, str, int)):
        return value
    if isinstance(value, float):
        return None if not math.isfinite(value) else value
    if isinstance(value, Decimal):
        return None if not value.is_finite() else value
    if isinstance(value, Mapping):
        return {str(k): _sanitize_rejected_json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_rejected_json_value(item) for item in value]

    import pandas as pd

    if pd.api.types.is_scalar(value):
        try:
            if bool(pd.isna(value)):
                return None
        except (TypeError, ValueError, ArithmeticError):
            pass
        if isinstance(value, Real) and not isinstance(value, bool):
            if isinstance(value, Integral):
                return int(value)
            numeric = float(value)
            return None if not math.isfinite(numeric) else numeric
        if hasattr(value, "item") and callable(value.item):
            scalar = value.item()
            if scalar is not value:
                return _sanitize_rejected_json_value(scalar)
        return value
    if hasattr(value, "tolist") and callable(value.tolist):
        converted = value.tolist()
        if converted is not value:
            return _sanitize_rejected_json_value(converted)
    return value


def _rejected_rows_frame(
    rejected_rows,
    *,
    league: str,
    season: str,
    run_id: str,
    phase: str,
    parser_stage: str,
):
    """Build the ``bronze.sofascore_rejected_rows`` journal frame (#1352)."""
    import pandas as pd

    rejected_at = datetime.now(timezone.utc).replace(tzinfo=None)
    frame = pd.DataFrame(
        [
            {
                "table_name": str(rejected.table),
                "natural_key": str(rejected.natural_key),
                "reason_code": str(rejected.code),
                "reason": str(rejected.message)[:2000],
                "row_json": json.dumps(
                    _sanitize_rejected_json_value(dict(rejected.row)),
                    default=str,
                    sort_keys=True,
                    allow_nan=False,
                ),
                "league": str(league),
                "season": str(season),
                "run_id": str(run_id),
                "phase": str(phase),
                "parser_stage": str(parser_stage),
                "rejected_at": rejected_at,
            }
            for rejected in rejected_rows
        ]
    )
    # One journal row per key and run: MERGE refuses duplicate source keys.
    return frame.drop_duplicates(subset=_REJECTED_ROWS_NATURAL_KEY)


def _rejected_rows_summary(rejected_rows) -> dict:
    summary: dict = {}
    for rejected in rejected_rows:
        by_code = summary.setdefault(str(rejected.table), {})
        by_code[str(rejected.code)] = by_code.get(str(rejected.code), 0) + 1
    return summary


def _write_json_atomic(path: str, payload: object) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    rendered = (json.dumps(payload, default=str) + "\n").encode("utf-8")
    fd, temporary = tempfile.mkstemp(prefix=f".{target.name}.", dir=str(target.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(rendered)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _restamp_trino_queries(path: str) -> None:
    """Refresh ``traffic.trino_queries`` of an already written report (#1357).

    Touches only that one field, after raw and manifest are durable; a report
    that is missing, unreadable or has no ``traffic`` is left as it is.
    """
    try:
        with open(path) as f:
            payload = json.load(f)
    except (OSError, ValueError):
        return
    traffic = payload.get("traffic") if isinstance(payload, dict) else None
    if not isinstance(traffic, dict):
        return
    from scrapers.sofascore import trino_accounting

    traffic["trino_queries"] = trino_accounting.snapshot()
    try:
        _write_json_atomic(path, payload)
    except OSError as e:
        logger.warning("Could not restamp trino_queries in %s: %s", path, e)


# #1358: the refresh lane hands a scope its own ceilings in the environment.
# The runner stops taking allocations this long before the task's timeout, so
# the final MERGE and the manifest flush still happen inside it.
SCOPE_STOP_MARGIN_SECONDS = 300
# An allocation is not interrupted once it runs, so it may start only if it
# fits even at this multiple of its estimate (Astra #1358, finding 4).
ALLOCATION_OVERRUN_FACTOR = 2


def _scope_capture_limits(environ=None) -> dict:
    """The refresh scope's ceilings; every one is absent outside that lane."""

    env = os.environ if environ is None else environ

    def _number(name):
        raw = str(env.get(name, "") or "").strip()
        return float(raw) if raw else None

    return {
        "deadline": _number("SOFASCORE_SCOPE_DEADLINE_EPOCH"),
        "byte_cap": _number("SOFASCORE_SCOPE_BYTE_CAP"),
        "max_matches": _number("SOFASCORE_SCOPE_MAX_MATCHES"),
        "seconds_per_match": _number("SOFASCORE_REFRESH_SECONDS_PER_MATCH") or 15.0,
    }


def _projected_player_batch_seconds(batch_specs, engine=None) -> float:
    """Conservative wall-clock estimate for one player allocation batch (#1374).

    Tracks the engine's live rate limiter (including HTTP 429 fallback down to
    20 req/min) so a batch is not launched when it would overrun Airflow's
    SIGTERM deadline and orphan its gateway lease.
    """
    seconds_per_request = 3.0  # conservative 20 req/min default
    limiter = getattr(engine, "rate_limiter", None)
    cfg = getattr(limiter, "config", None)
    max_requests = getattr(cfg, "max_requests", None)
    window_seconds = getattr(cfg, "window_seconds", None)
    if (
        isinstance(max_requests, (int, float))
        and max_requests > 0
        and isinstance(window_seconds, (int, float))
        and window_seconds > 0
    ):
        seconds_per_request = float(window_seconds) / float(max_requests)
    else:
        raw_rpm = os.environ.get("SOFASCORE_RATE_LIMIT_PER_MINUTE", "").strip()
        try:
            rpm = float(raw_rpm)
            if rpm > 0:
                seconds_per_request = 60.0 / rpm
        except ValueError:
            pass
    return 30.0 + len(batch_specs) * seconds_per_request


def _capture_stop_reason(limits, spent_bytes, matches, now=None):
    """Why the next allocation of ``matches`` must not start, or ``None``."""

    byte_cap = limits.get("byte_cap")
    if byte_cap is not None:
        # The next allocation is charged at the scope's own bytes per match,
        # so the cap stops the pass before it, not after it overran.
        per_match = (
            byte_cap / limits["max_matches"] if limits.get("max_matches") else 0
        )
        if spent_bytes >= byte_cap or spent_bytes + matches * per_match > byte_cap:
            return "byte_cap"
    deadline = limits.get("deadline")
    if deadline is not None:
        now = time.time() if now is None else now
        projected = now + ALLOCATION_OVERRUN_FACTOR * matches * float(
            limits.get("seconds_per_match") or 15.0
        )
        if projected > deadline - SCOPE_STOP_MARGIN_SECONDS:
            return "time_budget"
    return None


def _replay_would_hit(capture_runtime, spec) -> bool:
    """Whether an offline replay of ``spec`` succeeds (``CaptureEngine.capture``).

    A target outside the scope's signed slice may only be replayed if its
    saved answer is one the engine accepts offline; anything else (no raw, a
    403/429/5xx raw) is the next run's (Astra #1358, finding 1).
    """

    from scrapers.sofascore.manifest import ManifestStatus
    from scrapers.sofascore.raw_store import RawPayloadNotFound

    if not spec.supported:
        return True
    try:
        _, raw = capture_runtime.raw_store.load_bytes(spec.raw_target)
    except RawPayloadNotFound:
        raw = None
    if raw is not None:
        return (
            200 <= raw.http_status < 300
            or raw.http_status in spec.not_supported_http_statuses
            or raw.http_status in spec.legitimate_empty_http_statuses
        )
    existing = capture_runtime.manifest_store.get(spec.key)
    return bool(
        existing is not None
        and existing.is_terminal
        and not (existing.raw_content_hash or existing.raw_blob_key)
        and (
            existing.status == ManifestStatus.NOT_SUPPORTED
            or (
                existing.status == ManifestStatus.LEGITIMATE_EMPTY
                and existing.http_status in spec.legitimate_empty_http_statuses
            )
        )
    )


def _flush_manifest_store(manifest_store) -> None:
    """Force pending batched manifest records into durable Iceberg state."""
    flush = getattr(manifest_store, "flush", None)
    if callable(flush):
        flush()


def _signed_history_match_ids(
    workload_plan, workload_allocations, *, force_replace=False, offline_replay=False,
):
    """Authorize an exact controller universe through the canonical signed plan."""
    from dags.scripts.run_sofascore_scope_cycle import _history_match_ids
    from scrapers.sofascore.workload_runtime import target_ids

    explicit_ids = _history_match_ids()
    if explicit_ids is None:
        return None
    if offline_replay and workload_plan is None and not force_replace:
        # #1367: the offline replay lane has no signed plan by design; the
        # scope cycle already validated and normalized this exact universe.
        return explicit_ids
    if workload_plan is None or force_replace or offline_replay:
        raise RuntimeError("history match IDs require a signed plan without force/offline overrides")
    workload_plan.verify()
    if any(
        allocation not in workload_plan.allocations or allocation.scope != "match"
        for allocation in workload_allocations
    ):
        raise RuntimeError("history allocations are absent from the signed workload plan")
    signed_ids = tuple(sorted(
        (target for allocation in workload_allocations for target in target_ids(allocation)),
        key=int,
    ))
    if signed_ids != explicit_ids or workload_plan.freshness_key("match") != "final":
        raise RuntimeError("history match IDs differ from the signed workload plan")
    from dags.scripts.prepare_sofascore_workload import _scope_max_matches

    scope_cap = _scope_max_matches()
    if scope_cap is not None and len(explicit_ids) > scope_cap:
        raise RuntimeError("history match IDs exceed SOFASCORE_SCOPE_MAX_MATCHES")
    return explicit_ids


def _signed_recheck_match_ids(
    workload_plan, workload_allocations, *, force_replace=False, offline_replay=False,
):
    """Authorize an explicit post-maturity recheck match universe (#2768)."""
    from dags.scripts.run_sofascore_scope_cycle import _recheck_match_ids
    from scrapers.sofascore.workload_runtime import target_ids

    recheck_ids = _recheck_match_ids()
    if recheck_ids is None:
        return None
    if workload_plan is None or not force_replace or offline_replay:
        raise RuntimeError("recheck match IDs require a signed plan with force_replace and without offline_replay")
    workload_plan.verify()
    if any(
        allocation not in workload_plan.allocations or allocation.scope != "match"
        for allocation in workload_allocations
    ):
        raise RuntimeError("recheck allocations are absent from the signed workload plan")
    signed_ids = tuple(sorted(
        (target for allocation in workload_allocations for target in target_ids(allocation)),
        key=int,
    ))
    if signed_ids != recheck_ids or not workload_plan.freshness_key("match").startswith("repair-"):
        raise RuntimeError("recheck match IDs differ from the signed repair workload plan")
    from dags.scripts.prepare_sofascore_workload import _scope_max_matches

    scope_cap = _scope_max_matches()
    if scope_cap is not None and len(recheck_ids) > scope_cap:
        raise RuntimeError("recheck match IDs exceed SOFASCORE_SCOPE_MAX_MATCHES")
    return recheck_ids


def _control_matches(runtime, specs, allocations, schedule_ids, *, chronology_known):
    """Select at most three late targets already covered by signed allocations."""
    from scrapers.sofascore.workload_runtime import target_ids
    from scrapers.sofascore.raw_store import RawPayloadNotFound

    signed = tuple(dict.fromkeys(target for allocation in allocations
                                 for target in target_ids(allocation)))
    if not signed:
        return (), "unknownchronology:target_order"
    event_specs = {spec.key.target_id: spec for spec in specs
                   if spec.key.endpoint == "event"}
    timestamps = {}
    for target in signed:
        spec = event_specs.get(target)
        if spec is None:
            break
        try:
            body, raw = runtime.raw_store.load_bytes(spec.raw_target)
        except RawPayloadNotFound:
            break
        if not 200 <= raw.http_status < 300:
            break
        try:
            timestamp = json.loads(body)["event"]["startTimestamp"]
        except (ValueError, TypeError, KeyError):
            break
        if not isinstance(timestamp, (int, float)) or isinstance(timestamp, bool):
            break
        timestamps[target] = timestamp
    if len(timestamps) == len(signed):
        return tuple(sorted(signed, key=lambda target: (timestamps[target], target))[-3:]), "saved_event:startTimestamp"
    if chronology_known:
        # The existing schedule query returns max(start_timestamp) DESC.
        signed_set = set(signed)
        ordered = tuple(dict.fromkeys(str(target) for target in schedule_ids
                                      if str(target) in signed_set))
        if len(ordered) == len(signed):
            return ordered[:3], "bronze_schedule:start_timestamp"
    return signed[-3:], "unknownchronology:target_order"


def _availability_report(runtime, specs, source_tournament_id, source_season_id,
                         control_match_ids):
    from scrapers.sofascore.pipeline import scope_endpoint_availability

    list_scope = getattr(runtime.manifest_store, "list_for_scope", None)
    records = (list_scope(source_tournament_id, source_season_id)
               if callable(list_scope) else
               [record for spec in specs
                if (record := runtime.manifest_store.get(spec.key)) is not None])
    return scope_endpoint_availability(
        records, source_tournament_id=source_tournament_id,
        source_season_id=source_season_id, control_match_ids=control_match_ids,
    )


def _run_match_capture(
    leagues: List[str],
    season: int,
    limit: Optional[int],
    output_path: str,
    *,
    capture_runtime,
    workload_plan,
    workload_allocations=(),
    force_replace: bool = False,
    offline_replay: bool = False,
) -> int:
    """#751 PR1+PR2 — consolidated per-match capture entrypoint.

    One warmed Camoufox session feeds five data tables plus a status manifest
    from the same captured
    ``/lineups`` + ``/event`` + ``/statistics`` + ``/shotmap`` payloads:
    ``sofascore_player_ratings``, ``sofascore_event_player_stats``,
    ``sofascore_match_stats``, ``sofascore_event_shotmap`` and
    ``sofascore_venue`` — replacing separate Turnstile-blocked passes. The
    secondary tables come essentially
    free with the ratings capture (no per-player ``/player/{pid}/statistics``
    call). Every declared event endpoint must reach success or a schema-valid
    legitimate-empty state; an empty normalized frame is written only when the
    source payload explicitly permits it.

    #842 incremental: the endpoint-status manifest skips terminally completed
    matches (finished-match data is immutable; re-capturing the whole season
    daily burned ~1.6 GB of residential proxy per run). It distinguishes valid
    empty/404 answers from retryable misses. Only incomplete/new matches are
    captured; each frame is incrementally merged by its natural key.
    ``--force-replace`` deliberately re-captures endpoints for repairs while
    retaining the same incremental writer contract.

    Exit codes: 0 ok (including a no-op) / 3 ReplaceGuard / 1 hard failure.
    """
    from scrapers.base.base_scraper import ReplaceGuardError
    from scrapers.sofascore import SofaScoreScraper
    from scrapers.sofascore.scraper import _season_label

    league = leagues[0]
    season_short = _season_label(league, season)
    season_alias = _compatible_legacy_season_alias(
        league,
        season,
        season_short,
    )
    started = time.monotonic()
    scope_limits = _scope_capture_limits()
    # Matches this pass leaves for the next run (#1358) and why.
    deferred_targets: set = set()
    stop_reason = None
    spent_bytes = 0

    logger.info(
        "match_capture: league=%s season=%s (short=%s) limit=%s",
        league,
        season,
        season_short,
        limit,
    )

    try:
        source_tournament_id, source_season_id = _source_context(
            league, season, season_short
        )
        explicit_ids = _signed_history_match_ids(
            workload_plan, workload_allocations,
            force_replace=force_replace, offline_replay=offline_replay,
        )
        recheck_ids = _signed_recheck_match_ids(
            workload_plan, workload_allocations,
            force_replace=force_replace, offline_replay=offline_replay,
        )
        if explicit_ids is not None and recheck_ids is not None:
            raise RuntimeError("history match IDs and recheck match IDs are mutually exclusive")
        active_explicit_ids = explicit_ids if explicit_ids is not None else recheck_ids
        match_ids = (
            list(active_explicit_ids) if active_explicit_ids is not None
            else _resolve_match_ids_from_bronze(
                league, season_short, None, source_season_id=source_season_id
            )
        )
        if not match_ids and season_alias and active_explicit_ids is None:
            match_ids = _resolve_match_ids_from_bronze(
                league, season_alias, None, source_season_id=source_season_id
            )
    except Exception as exc:
        message = f"Schedule match-id probe failed: {exc}"
        logger.error(message)
        _write_results(
            output_path,
            {
                "entity": ENTITY_MATCH_CAPTURE,
                "tables": [],
                "errors": [message],
                "fallback": False,
            },
        )
        return 1

    if len(leagues) != 1:
        error = (
            "capture requires exactly one registry competition per logical "
            f"task; received {leagues!r}"
        )
        logger.error(error)
        _write_results(
            output_path,
            {
                "entity": ENTITY_MATCH_CAPTURE,
                "tables": [],
                "errors": [f"competition_scope: {error}"],
                "traffic": {
                    "paid_proxy_bytes": 0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "requests": 0,
                    # Failed closed before any capture: provably no source
                    # request (#1351 — the quarantine streak reads this).
                    "source_request_count": 0,
                },
            },
        )
        return 1
    if match_ids:
        logger.info(
            "Resolved %d match_ids from bronze.sofascore_schedule", len(match_ids)
        )
    else:
        logger.warning(
            "bronze.sofascore_schedule empty for league=%s season=%s — "
            "standalone source discovery is forbidden.",
            league,
            season_short,
        )

    results = {
        "entity": ENTITY_MATCH_CAPTURE,
        "tables": [],
        "rows": 0,  # player_ratings rows (primary)
        "matches_with_ratings": 0,
        "eps_rows": 0,
        "eps_matches": 0,
        "match_stats_rows": 0,
        "match_stats_matches": 0,
        "shotmap_rows": 0,
        "shotmap_matches": 0,
        "venue_rows": 0,
        "venue_matches": 0,
        "event_rows": 0,
        "participant_rows": 0,
        "incident_rows": 0,
        "incident_matches": 0,
        "capture_status_rows": 0,
        "matches_complete": 0,
        "matches_total": 0,  # resolved before skip-existing (#842)
        "matches_skipped_existing": 0,  # already in bronze → not re-captured
        "fallback": False,
        "fallback_reason": None,
        "errors": [],
    }
    results["evidence_identity"] = _capture_identity(
        league, season_short, source_tournament_id, source_season_id
    )
    endpoint_plan = None
    endpoint_specs = {}
    pipeline_results = []
    live_traffic = None

    try:
        from scrapers.sofascore.pipeline import (
            EVENT_PATHS,
            build_event_spec,
            endpoint_resume_plan,
        )

        if not match_ids:
            # A season that has not kicked off yet publishes a schedule whose
            # matches are all upcoming: "nothing finished to capture" is the
            # calendar speaking, not a producer failure, and must not redden the
            # run for every league waiting for its first matchday (#1109).
            # A schedule that is absent altogether still refuses -- that is the
            # case the raw-manifest guard exists for.
            if _season_is_unstarted(league, season, season_short):
                logger.info(
                    "No finished matches for league=%s season=%s yet — "
                    "season has not started; capturing nothing.",
                    league,
                    season_short,
                )
                results["fallback_reason"] = UNSTARTED_SEASON_REASON
                results["traffic"] = {
                    "paid_proxy_bytes": 0,
                    "paid_proxy_mb": 0.0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "request_count": 0,
                    "cache_hit_rate": 1.0,
                    "endpoint_completeness": 1.0,
                }
                _write_results(output_path, results)
                return 0
            raise RuntimeError(
                "bronze schedule has no finished event ids; refusing "
                "browser/source fallback outside the common raw manifest"
            )
        # #1357: one manifest SELECT for the scope before the resume plan.
        from scrapers.sofascore.manifest import preload_manifest_scope

        preload_manifest_scope(
            capture_runtime.manifest_store, source_tournament_id, source_season_id
        )
        canonical_url = _tournament_canonical_url(league, source_tournament_id)
        freshness_key = _planned_freshness_key(
            workload_plan,
            "match",
            f"repair-{capture_runtime.engine.run_id}" if force_replace else "final",
        )
        specs = [
            build_event_spec(
                source_tournament_id=source_tournament_id,
                source_season_id=source_season_id,
                target_id=match_id,
                endpoint=endpoint,
                freshness_key=freshness_key,
                paid_proxy=True,
                allow_not_supported_404=(recheck_ids is not None),
            )
            for match_id in match_ids
            for endpoint in EVENT_PATHS
        ]
        endpoint_specs = {
            (spec.key.target_id, spec.key.endpoint): spec for spec in specs
        }
        endpoint_plan = (
            {str(match_id): tuple(EVENT_PATHS) for match_id in match_ids}
            if force_replace or offline_replay
            else endpoint_resume_plan(capture_runtime.manifest_store, specs)
        )
        # Matches already held by a rejected row (#1352): replaying them is a
        # quarantine repeat, not fresh data.
        quarantined_before = frozenset(
            target
            for (target, _endpoint), spec in endpoint_specs.items()
            if target in endpoint_plan
            and _held_before(capture_runtime.manifest_store.get(spec.key))
        )
        total = len(match_ids)
        all_match_ids = list(match_ids)
        match_ids = [
            match_id for match_id in match_ids if str(match_id) in endpoint_plan
        ]
        results["matches_total"] = total
        results["matches_skipped_existing"] = total - len(match_ids)
        logger.info(
            "Endpoint resume plan: %d endpoints over %d matches, %d matches "
            "skipped as terminal",
            sum(len(endpoints) for endpoints in endpoint_plan.values()),
            len(match_ids),
            total - len(match_ids),
        )
        if limit:
            match_ids = match_ids[: int(limit)]
        if not match_ids:
            # Only a pass with nothing to capture probes for lost status rows:
            # it is the pass a still-open season repeats (#1957).
            if all_match_ids and not limit:
                _repair_terminal_capture_status(
                    capture_runtime, endpoint_specs, all_match_ids, results,
                    league=league, season=season, season_short=season_short,
                )
            results["traffic"] = {
                "paid_proxy_bytes": 0,
                "paid_proxy_mb": 0.0,
                "browser_sessions": 0,
                "browser_navigations": 0,
                "request_count": 0,
                "cache_hit_rate": 1.0,
                "endpoint_completeness": 1.0,
            }
            _write_results(output_path, results)
            return 0
        control_ids, control_basis = _control_matches(
            capture_runtime, specs, workload_allocations, match_ids,
            chronology_known=active_explicit_ids is None,
        )
        results["endpoint_availability"] = {
            "control_match_ids": list(control_ids),
            "control_basis": control_basis,
            "before": _availability_report(
                capture_runtime, specs, source_tournament_id, source_season_id,
                control_ids,
            ),
        }
    except Exception as exc:
        results["errors"].append(f"capture_engine: {exc}")
        results["traffic"] = {
            "paid_proxy_bytes": 0,
            "paid_proxy_mb": 0.0,
            "browser_sessions": 0,
            "browser_navigations": 0,
            "request_count": 0,
        }
        _write_results(output_path, results)
        return 1

    scraper = None
    try:
        with SofaScoreScraper(
            leagues=[league],
            seasons=[season],
        ) as scraper:
            if offline_replay:
                from scrapers.sofascore.pipeline import replay_event_specs

                replay_specs = [
                    endpoint_specs[(str(match_id), endpoint)]
                    for match_id in match_ids
                    for endpoint in endpoint_plan[str(match_id)]
                ]
                pipeline_results = replay_event_specs(capture_runtime, replay_specs)
                frames = _materialize_endpoint_results(
                    scraper,
                    pipeline_results,
                    league=league,
                    season=season_short,
                    held=quarantined_before,
                )
            else:
                from scrapers.sofascore.live_capture import capture_live_specs
                from scrapers.sofascore.pipeline import (
                    replay_event_specs,
                )
                from scrapers.sofascore.workload_runtime import target_ids

                live_specs = [
                    endpoint_specs[(str(match_id), endpoint)]
                    for match_id in match_ids
                    for endpoint in endpoint_plan[str(match_id)]
                ]
                if workload_plan is None:
                    pipeline_results, live_traffic = capture_live_specs(
                        capture_runtime,
                        live_specs,
                        canonical_url=canonical_url,
                        scope=f"{league}:{season_short}",
                        entity=ENTITY_MATCH_CAPTURE,
                        tolerate_schema_error=True,
                    )
                else:
                    remaining_specs = {spec.key: spec for spec in live_specs}
                    traffic_parts = []
                    from scrapers.sofascore.camoufox_capture import SofascoreBrowserHost

                    with SofascoreBrowserHost():
                        for allocation in workload_allocations:
                            batch_ids = set(target_ids(allocation))
                            batch_specs = [
                                spec
                                for spec in live_specs
                                if spec.key.target_id in batch_ids
                            ]
                            if batch_specs and stop_reason is None:
                                stop_reason = _capture_stop_reason(
                                    scope_limits,
                                    spent_bytes,
                                    len({spec.key.target_id for spec in batch_specs}),
                                )
                            if batch_specs and stop_reason is not None:
                                # #1358: this allocation is the next run's.  Its
                                # specs leave the pass whole: none of them may be
                                # replayed as if it had been captured.
                                deferred_targets.update(
                                    spec.key.target_id for spec in batch_specs
                                )
                                for spec in batch_specs:
                                    remaining_specs.pop(spec.key, None)
                                continue
                            if batch_specs:
                                captured, batch_traffic = capture_live_specs(
                                    capture_runtime,
                                    batch_specs,
                                    canonical_url=canonical_url,
                                    scope=f"{league}:{season_short}",
                                    entity=ENTITY_MATCH_CAPTURE,
                                    tolerate_schema_error=True,
                                    workload_plan=workload_plan,
                                    allocation_id=allocation.allocation_id,
                                    attempt_id=(
                                        os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "1")
                                        + ":"
                                        + allocation.allocation_id
                                    ),
                                )
                                pipeline_results.extend(captured)
                                traffic_parts.append(batch_traffic)
                                spent_bytes += int(
                                    (batch_traffic or {}).get("paid_proxy_bytes", 0)
                                    or 0
                                )
                                for spec in batch_specs:
                                    remaining_specs.pop(spec.key, None)
                    if (
                        remaining_specs
                        and scope_limits["max_matches"] is not None
                        and not force_replace
                    ):
                        # #1358: the signed plan was cut to the scope's match
                        # ceiling.  A target it did not allocate and that an
                        # offline replay cannot serve is the next run's, not a
                        # hole.
                        unreplayable = {
                            spec.key.target_id
                            for spec in remaining_specs.values()
                            if not _replay_would_hit(capture_runtime, spec)
                        }
                        if unreplayable:
                            deferred_targets.update(unreplayable)
                            stop_reason = stop_reason or "match_cap"
                            remaining_specs = {
                                key: spec
                                for key, spec in remaining_specs.items()
                                if spec.key.target_id not in unreplayable
                            }
                    if remaining_specs:
                        if not workload_allocations and not force_replace:
                            # C5: a signed plan with no allocation for this
                            # partition is a league the planner dropped (C4:
                            # season raw incomplete / planning failed) — its
                            # pending endpoints without raw cannot be replay
                            # hits.  Name that instead of an OfflineReplayMiss
                            # on the first spec.
                            from scrapers.sofascore.raw_store import RawPayloadNotFound

                            for spec in remaining_specs.values():
                                try:
                                    capture_runtime.raw_store.load_bytes(spec.raw_target)
                                except RawPayloadNotFound:
                                    raise RuntimeError(
                                        "partition was dropped by the planner (no "
                                        "signed allocations); see "
                                        "prepare_sofascore_target_plan stderr"
                                    ) from None
                        # Unallocated targets may only be local replay hits.
                        pipeline_results.extend(
                            replay_event_specs(
                                capture_runtime,
                                list(remaining_specs.values()),
                            )
                        )
                    live_traffic = _merge_live_traffic(traffic_parts)
                if deferred_targets:
                    match_ids = [
                        match_id
                        for match_id in match_ids
                        if str(match_id) not in deferred_targets
                    ]
                    results["partial"] = {
                        "remaining_matches": len(deferred_targets),
                        "stop_reason": stop_reason,
                        "elapsed_s": round(time.monotonic() - started, 1),
                        "bytes": spent_bytes,
                    }
                    logger.warning(
                        "match_capture stops early (%s): %d matches left for "
                        "the next run",
                        stop_reason,
                        len(deferred_targets),
                    )
                    if not pipeline_results:
                        # Nothing was captured or replayed: no projection to
                        # commit and no manifest to flush.
                        results["traffic"] = _logical_capture_traffic(
                            capture_runtime.engine,
                            live_traffic,
                        )
                        _write_results(output_path, results)
                        return 0
                expected = {
                    (str(match_id), endpoint)
                    for match_id in match_ids
                    for endpoint in endpoint_plan[str(match_id)]
                }
                observed = {
                    (
                        result.manifest.key.target_id,
                        result.manifest.key.endpoint,
                    )
                    for result in pipeline_results
                }
                if expected - observed:
                    raise RuntimeError(
                        "raw-first capture lost endpoint records: "
                        + repr(sorted(expected - observed))
                    )
                frames = _materialize_endpoint_results(
                    scraper,
                    pipeline_results,
                    league=league,
                    season=season_short,
                    held=quarantined_before,
                )
            rejected_rows = frames.pop("rejected_rows", [])
            rejected_match_ids = frames.pop("rejected_match_ids", frozenset())
            all_rejected = frames.pop("all_rejected", None)
            held_records = []
            if rejected_match_ids:
                pipeline_results, held_records = _hold_rejected_matches(
                    pipeline_results, rejected_match_ids, rejected_rows
                )
            if all_rejected and (
                not rejected_match_ids or rejected_match_ids - quarantined_before
            ):
                # Fresh data refused wholesale: parser/contract defect, red.
                # The matches are held first, so the next pass is a quarantine
                # replay (journal, green) instead of a free red loop.
                for record in held_records:
                    capture_runtime.manifest_store.upsert(record)
                _flush_manifest_store(capture_runtime.manifest_store)
                raise RuntimeError(all_rejected)
            results["traffic"] = _logical_capture_traffic(
                capture_runtime.engine,
                live_traffic,
            )
            ratings_df = frames.get("player_ratings")
            lineup_df = frames.get("lineups")
            eps_df = frames.get("event_player_stats")
            stats_df = frames.get("match_stats")
            shot_df = frames.get("event_shotmap")
            venue_df = frames.get("venue")
            event_df = frames.get("events")
            participant_df = frames.get("event_participants")
            incident_df = frames.get("incidents")
            status_df = frames.get("capture_status")
            ratings_empty = ratings_df is None or ratings_df.empty
            lineup_empty = lineup_df is None or lineup_df.empty
            eps_empty = eps_df is None or eps_df.empty
            stats_empty = stats_df is None or stats_df.empty
            shot_empty = shot_df is None or shot_df.empty
            venue_empty = venue_df is None or venue_df.empty
            event_empty = event_df is None or event_df.empty
            participant_empty = participant_df is None or participant_df.empty
            incident_empty = incident_df is None or incident_df.empty
            if status_df is None or status_df.empty:
                raise RuntimeError(
                    "common capture produced no endpoint-status projection"
                )
            status_empty = False
            complete_status_rows = None
            if pipeline_results:
                # Endpoint resume hands this pass only the nonterminal
                # endpoints, so ``status_df`` reports every endpoint closed in
                # an earlier pass as ``missing``. Judge terminality by the same
                # full long-manifest projection the compatibility status commit
                # uses below (#1260), and reuse the rows there.
                from scrapers.sofascore.adapters import project_legacy_match_status

                complete_status_rows = project_legacy_match_status(
                    _complete_manifest_records_for_projection(
                        capture_runtime.manifest_store,
                        endpoint_specs,
                        pipeline_results,
                    ),
                    league=league,
                    season=season_short,
                    endpoints=(
                        "event",
                        "lineups",
                        "statistics",
                        "shotmap",
                        "incidents",
                    ),
                )
                # A match held back by a rejected row (#1352) is reported in
                # rejected_rows, not as a nonterminal capture.
                all_status_terminal = bool(complete_status_rows) and all(
                    bool(row["capture_complete"])
                    for row in complete_status_rows
                    if str(row["match_id"]) not in rejected_match_ids
                )
            else:
                all_status_terminal = bool(
                    status_df["capture_complete"].fillna(False).astype(bool).all()
                )

            if ratings_empty and eps_empty and not all_status_terminal:
                raise RuntimeError(
                    "match capture has nonterminal endpoint states; refusing "
                    "to publish incomplete normalized data: "
                    + _incomplete_endpoint_summary(
                        complete_status_rows
                        if complete_status_rows is not None
                        else status_df.to_dict("records")
                    )
                )
            elif ratings_empty and eps_empty:
                logger.warning(
                    "All %d match captures are terminally empty/not available; "
                    "committing status without fallback.",
                    len(status_df),
                )

            # Every captured frame is a delta over immutable finished matches.
            # Iceberg MERGE updates/inserts only its natural keys: no pandas
            # full-partition read, no partition rewrite, and no shrink window.
            # One table-group writer-lock span serializes match Bronze commits
            # across processes; rejected_rows and manifest use their own keys.
            from scrapers.sofascore.writer_lock import scoped_bronze_writer_lock

            with scoped_bronze_writer_lock("matches"):
                if not stats_empty:
                    spath = _save_publication(scraper, results,
                        df=stats_df,
                        table_name="sofascore_match_stats",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "period",
                            "stat_group",
                            "statistic_key",
                        ],
                    )
                    results["tables"].append(spath)
                    results["match_stats_rows"] = int(len(stats_df))
                    results["match_stats_matches"] = int(stats_df["match_id"].nunique())
                    logger.info(
                        "Saved %d match_stats rows -> %s",
                        results["match_stats_rows"],
                        spath,
                    )

                # event_shotmap is a required endpoint state. A schema-valid empty
                # payload has no rows to merge; any non-empty payload is committed
                # before the completion markers below.
                if not shot_empty:
                    shpath = _save_publication(scraper, results,
                        df=shot_df,
                        table_name="sofascore_event_shotmap",
                        partition_cols=["league", "season"],
                        natural_keys=["league", "season", "match_id", "shot_id"],
                    )
                    results["tables"].append(shpath)
                    results["shotmap_rows"] = int(len(shot_df))
                    results["shotmap_matches"] = int(shot_df["match_id"].nunique())
                    logger.info(
                        "Saved %d shotmap rows -> %s", results["shotmap_rows"], shpath
                    )

                # venue (#753) — one row per match from the SAME capture pass;
                # full-state refresh like the others. Best-effort: empty when the
                # event payload carried no venue.
                if not venue_empty:
                    vpath = _save_publication(scraper, results,
                        df=venue_df,
                        table_name="sofascore_venue",
                        partition_cols=["league", "season"],
                        natural_keys=["league", "season", "game_id"],
                    )
                    results["tables"].append(vpath)
                    results["venue_rows"] = int(len(venue_df))
                    results["venue_matches"] = int(venue_df["game_id"].nunique())
                    logger.info("Saved %d venue rows -> %s", results["venue_rows"], vpath)

                if not event_empty:
                    evpath = _save_publication(scraper, results,
                        df=event_df,
                        table_name="sofascore_events",
                        partition_cols=["league", "season"],
                        natural_keys=["league", "season", "match_id"],
                    )
                    results["tables"].append(evpath)
                    results["event_rows"] = int(len(event_df))

                if not participant_empty:
                    eppath = _save_publication(scraper, results,
                        df=participant_df,
                        table_name="sofascore_event_participants",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "team_id",
                        ],
                    )
                    results["tables"].append(eppath)
                    results["participant_rows"] = int(len(participant_df))

                if not incident_empty:
                    ipath = _save_publication(scraper, results,
                        df=incident_df,
                        table_name="sofascore_incidents",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "incident_id",
                        ],
                    )
                    results["tables"].append(ipath)
                    results["incident_rows"] = int(len(incident_df))
                    results["incident_matches"] = int(incident_df["match_id"].nunique())

                # Save the two lineup-derived data tables after optional payloads;
                # the explicit status manifest below is the only completion marker.
                if not lineup_empty:
                    lpath = _save_publication(scraper, results,
                        df=lineup_df,
                        table_name="sofascore_lineups",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "player_id",
                        ],
                    )
                    results["tables"].append(lpath)
                    results["lineup_rows"] = int(len(lineup_df))
                    results["lineup_matches"] = int(lineup_df["match_id"].nunique())
                    if "is_unused_substitute" in lineup_df.columns:
                        results["unused_substitutes"] = int(
                            lineup_df["is_unused_substitute"]
                            .fillna(False)
                            .astype(bool)
                            .sum()
                        )

                if not eps_empty:
                    epath = _save_publication(scraper, results,
                        df=eps_df,
                        table_name="sofascore_event_player_stats",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "player_id",
                        ],
                    )
                    results["tables"].append(epath)
                    results["eps_rows"] = int(len(eps_df))
                    results["eps_matches"] = int(eps_df["match_id"].nunique())
                    logger.info("Saved %d eps rows -> %s", results["eps_rows"], epath)

                # Ratings remains the primary data table, but is not used as status.
                if not ratings_empty:
                    rpath = _save_publication(scraper, results,
                        df=ratings_df,
                        table_name="sofascore_player_ratings",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "match_id",
                            "player_id",
                        ],
                    )
                    results["tables"].append(rpath)
                    results["rows"] = int(len(ratings_df))
                    results["matches_with_ratings"] = int(ratings_df["match_id"].nunique())
                    logger.info("Saved %d rating rows -> %s", results["rows"], rpath)

                # Compatibility status must commit before the canonical long
                # manifest becomes terminal. If this write fails, exact raw stays
                # replayable and the retry repairs status with zero source traffic.
                if not status_empty and not pipeline_results:
                    cpath = _save_publication(scraper, results,
                        df=status_df,
                        table_name=_MATCH_CAPTURE_STATUS_TABLE,
                        partition_cols=["league", "season"],
                        natural_keys=["league", "season", "match_id"],
                    )
                    results["tables"].append(cpath)
                    results["capture_status_rows"] = int(len(status_df))
                    results["matches_complete"] = int(
                        status_df.loc[
                            status_df["capture_complete"].fillna(False).astype(bool),
                            "match_id",
                        ].nunique()
                    )

                if pipeline_results:
                    compatibility_rows = complete_status_rows
                    if not compatibility_rows:
                        raise RuntimeError(
                            "long manifest cannot finalize without compatibility status"
                        )
                    if compatibility_rows:
                        import pandas as pd

                        compatibility = scraper._add_metadata(
                            pd.DataFrame(compatibility_rows),
                            "match_capture_status",
                        )
                        cpath = _save_publication(scraper, results,
                            df=compatibility,
                            table_name=_MATCH_CAPTURE_STATUS_TABLE,
                            partition_cols=["league", "season"],
                            natural_keys=["league", "season", "match_id"],
                        )
                        results["tables"].append(cpath)
                        results["capture_status_rows"] = len(compatibility)
                        results["matches_complete"] = int(
                            compatibility.loc[
                                compatibility["capture_complete"].astype(bool),
                                "match_id",
                            ].nunique()
                        )

            if rejected_rows:
                with scoped_bronze_writer_lock("rejected_rows"):
                    rjpath = _save_publication(scraper, results,
                        df=_rejected_rows_frame(
                            rejected_rows,
                            league=league,
                            season=season_short,
                            run_id=capture_runtime.engine.run_id,
                            phase="matches",
                            parser_stage="pre_merge_dq",
                        ),
                        table_name=_REJECTED_ROWS_TABLE,
                        partition_cols=["league", "season"],
                        natural_keys=_REJECTED_ROWS_NATURAL_KEY,
                    )
                    results["tables"].append(rjpath)
                results["rejected_rows"] = _rejected_rows_summary(rejected_rows)

            if pipeline_results:
                from dags.utils.sofascore_dq import (
                    CaptureExpectation,
                    validate_manifest_completeness,
                )
                from scrapers.sofascore.manifest import ManifestStatus
                from scrapers.sofascore.pipeline import (
                    finalize_materialized_results,
                    promote_repaired_results,
                )

                finalize_materialized_results(capture_runtime, pipeline_results)
                for record in held_records:
                    capture_runtime.manifest_store.upsert(record)
                promote_repaired_results(
                    capture_runtime,
                    [
                        result
                        for result in pipeline_results
                        if not _journaled_result(result, rejected_match_ids)
                    ],
                )
                # The commit-verification below must read durable state, not
                # the write-behind buffer.
                _flush_manifest_store(capture_runtime.manifest_store)
                results["endpoint_availability"]["after"] = _availability_report(
                    capture_runtime, specs, source_tournament_id, source_season_id,
                    control_ids,
                )
                observations = []
                expectations = []
                final_counts = {status.value: 0 for status in ManifestStatus}
                for result in pipeline_results:
                    key = result.manifest.key
                    committed = capture_runtime.manifest_store.get(key)
                    if committed is None:
                        raise RuntimeError(
                            f"manifest commit missing for {key.stable_id()}"
                        )
                    final_counts[committed.status.value] += 1
                    if _journaled_result(result, rejected_match_ids):
                        # Held back by a rejected row: journaled, not missing.
                        continue
                    observations.append(
                        {
                            **committed.key.__dict__,
                            "state": committed.status.value,
                            "updated_at": committed.updated_at,
                            "attempt": committed.attempts,
                        }
                    )
                    expectations.append(
                        CaptureExpectation(
                            endpoint=key.endpoint,
                            target_type=key.target_type,
                            target_id=key.target_id,
                            source_tournament_id=key.source_tournament_id,
                            source_season_id=key.source_season_id,
                            freshness_key=key.freshness_key,
                        )
                    )
                validate_manifest_completeness(expectations, observations).require()
                results["manifest_committed"] = True
                # The engine snapshot counts states as they were recorded
                # mid-pass, where every materialized endpoint is still a
                # deferred retryable_failure — a green run and a red one looked
                # alike (#1260). Report the committed states instead.
                results["traffic"]["status_counts"] = final_counts
                # Journaled instead of published (#1352): not terminal, so
                # endpoint_completeness stays honest (120/125 -> 0.96).
                results.update(
                    _endpoint_closure(
                        len(pipeline_results),
                        sum(
                            _journaled_result(result, rejected_match_ids)
                            for result in pipeline_results
                        ),
                    )
                )
                completeness = results["endpoint_completeness"]
                results["traffic"]["endpoint_completeness"] = completeness
                results["replay_cache"] = capture_runtime.engine.metrics.snapshot()

    except ReplaceGuardError as e:
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        results["traffic"]["status_counts_stage"] = "pre_finalize"
        msg = f"{REPLACE_GUARD_MARKER}: {e}"
        logger.error(msg)
        results["errors"].append(msg)
        _write_results(output_path, results)
        return 3
    except Exception as e:
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        results["traffic"]["status_counts_stage"] = "pre_finalize"
        logger.error("match_capture scrape failed hard: %s", e, exc_info=True)
        results["errors"].append(str(e))
        _write_results(output_path, results)
        return 1

    _write_results(output_path, results)
    return 0


def _run_player_capture(
    leagues: List[str],
    season: int,
    limit: Optional[int],
    output_path: str,
    *,
    capture_runtime,
    workload_plan,
    workload_allocations=(),
    force_replace: bool = False,
    offline_replay: bool = False,
) -> int:
    """#751 PR3 + PR3b — per-player capture entrypoint (profile + season stats).

    One navigation warms each bounded browser session. It writes
    ``sofascore_player_profile`` plus the exact target competition/season stats;
    later players use same-origin JSON fetches instead of another SPA load. Both
    outputs are natural-keyed deltas written through Iceberg MERGE.

    Season stats are secondary and may be a strict subset of profiles when the
    target competition exposes no aggregate. An empty stats frame is skipped
    without discarding valid profiles; the DAG row-floor warns on low coverage.

    Exit codes: 0 ok / 3 ReplaceGuard / 1 hard failure.
    """
    from scrapers.base.base_scraper import ReplaceGuardError
    from scrapers.sofascore import SofaScoreScraper
    from scrapers.sofascore.scraper import _season_label

    league = leagues[0]
    season_short = _season_label(league, season)
    results = {
        "entity": ENTITY_PLAYER_CAPTURE,
        "tables": [],
        "rows": 0,  # player_profile rows
        "profile_players": 0,
        "season_stats_rows": 0,  # player_season_stats rows (#751 PR3b)
        "season_stats_players": 0,
        "fallback": False,
        "fallback_reason": None,
        "errors": [],
    }

    # The canonical player path can fully replay/no-op before any browser is
    # considered. Profiles and aggregates are mutable during a season, so the
    # scheduled weekly task receives a stable ISO-week freshness key: Airflow
    # retries and same-week reruns are exact zero-traffic resume hits, while a
    # new weekly snapshot remains eligible for refresh.
    scraper = None
    try:
        from dags.utils.sofascore_dq import (
            validate_minimum_coverage,
            validate_season_alignment,
        )
        from scrapers.sofascore.manifest import ManifestStatus, preload_manifest_scope
        from scrapers.sofascore.pipeline import (
            PLAYER_PATHS,
            build_player_spec,
            endpoint_resume_plan,
            finalize_materialized_results,
            materialize_player_datasets,
            promote_repaired_results,
            replay_player_specs,
        )
        from scrapers.sofascore.season_pipeline import (
            plan_season_partition,
            squad_player_ids,
        )

        source_tournament_id, source_season_id = _source_context(
            league, season, season_short
        )
        # #1374/#1357: one manifest SELECT for the scope before both
        # plan_season_partition and endpoint_resume_plan (a retry reuses an
        # immutable players-plan.json without preloading in prepare_sofascore_workload).
        preload_manifest_scope(
            capture_runtime.manifest_store,
            source_tournament_id,
            source_season_id,
        )
        canonical_url = _tournament_canonical_url(league, source_tournament_id)
        season_plan = plan_season_partition(
            capture_runtime.raw_store,
            capture_runtime.manifest_store,
            source_tournament_id=source_tournament_id,
            source_season_id=source_season_id,
            freshness_key=_planned_freshness_key(
                workload_plan,
                "season",
                _season_freshness_key(
                    capture_runtime,
                    force_replace=False,
                    offline_replay=offline_replay,
                ),
            ),
            event_freshness_key=_planned_freshness_key(
                workload_plan,
                "match",
                "final",
            ),
            paid_proxy=True,
            max_pages=_season_max_pages(),
        )
        # `player_universe_ready`, not `complete`: a pending referee profile is
        # an attribute of the match, not evidence about who played, and it only
        # becomes discoverable after the match phase — demanding it here closed
        # the player branch for every league (dead since 2026-07-24).
        if not season_plan.player_universe_ready:
            raise RuntimeError(
                "season/squad manifest is incomplete; refusing a partial "
                "player universe"
            )
        gaps = list(getattr(season_plan, "player_universe_evidence_gaps", ()))
        results["player_universe_gaps"] = gaps
        results["source_incomplete"] = bool(gaps)
        registered_ids = set(squad_player_ids(capture_runtime.raw_store, season_plan))
        with SofaScoreScraper(
            leagues=[league],
            seasons=[season],
        ) as scraper:
            observed_ids = {
                str(value)
                for value in scraper._resolve_player_ids_from_bronze(
                    league, season_short, limit=None
                )
            }
            full_player_ids = sorted(
                registered_ids | observed_ids,
                key=int,
            )
            offline_player_env = os.environ.get("SOFASCORE_OFFLINE_PLAYER_IDS_JSON")
            if offline_player_env is not None:
                if not offline_replay:
                    raise RuntimeError(
                        "SOFASCORE_OFFLINE_PLAYER_IDS_JSON is only valid with "
                        "--offline-replay"
                    )
                from dags.scripts.prepare_sofascore_workload import (
                    normalize_explicit_match_ids,
                )

                full_player_ids = list(
                    normalize_explicit_match_ids(json.loads(offline_player_env))
                )
            if workload_plan is not None:
                from scrapers.sofascore.workload_plan import (
                    parse_qualified_work_unit,
                )
                from scrapers.sofascore.workload_runtime import partition_key

                expected_partition = partition_key(league, season_short)
                planned_universe = sorted(
                    (
                        target_id
                        for unit in workload_plan.player_universe_ids
                        for unit_partition, target_id in [
                            parse_qualified_work_unit(unit)
                        ]
                        if unit_partition == expected_partition
                    ),
                    key=int,
                )
                # An empty signature is not automatically a broken one: a
                # league still waiting for its first matchday is planned empty
                # on purpose (prepare_sofascore_workload). Falling through
                # leaves the decision to the schedule probe below, and the
                # unplanned-local check right after still refuses the case
                # that matters -- a plan that dropped players we can see.
                missing_local = set(planned_universe) - set(full_player_ids)
                if missing_local:
                    raise RuntimeError(
                        "signed player universe lost local squad/match evidence: "
                        + repr(sorted(missing_local, key=int)[:10])
                    )
                unplanned_local = set(full_player_ids) - set(planned_universe)
                if unplanned_local:
                    raise RuntimeError(
                        "local squad/match evidence contains players outside "
                        "the signed player plan; refusing to discard them: "
                        + repr(sorted(unplanned_local, key=int)[:10])
                    )
                full_player_ids = planned_universe
                if limit:
                    raise RuntimeError(
                        "production signed player capture cannot slice the full universe"
                    )
            player_ids = list(full_player_ids)
            if limit:
                player_ids = player_ids[: int(limit)]
            if not player_ids:
                # Same calendar case as the capture phase (#1109): a league
                # whose season has not kicked off has neither finished matches
                # nor a registered squad yet, and the signed season manifest is
                # complete -- the source simply published nobody. Refusing here
                # would keep the run red for every waiting league. A universe
                # that is empty for any other reason still fails closed.
                if _season_is_unstarted(league, season, season_short):
                    logger.info(
                        "No player universe for league=%s season=%s yet — "
                        "season has not started; capturing nothing.",
                        league,
                        season_short,
                    )
                    results["fallback_reason"] = UNSTARTED_SEASON_REASON
                    results["traffic"] = {
                        "paid_proxy_bytes": 0,
                        "paid_proxy_mb": 0.0,
                        "browser_sessions": 0,
                        "browser_navigations": 0,
                        "request_count": 0,
                        "cache_hit_rate": 1.0,
                        "endpoint_completeness": 1.0,
                    }
                    _write_results(output_path, results)
                    return 0
                raise RuntimeError(
                    "player universe is empty; refusing source/browser "
                    "fallback outside the common manifest"
                )

            import pandas as pd

            # Commit the complete, signed pre-slice universe before any
            # paid player batch. A later batch failure cannot hide players
            # from endpoint-completeness DQ or create a 100% tiny subset.
            universe_df = scraper._add_metadata(
                pd.DataFrame(
                    [
                        {
                            "player_id": player_id,
                            "in_registered_squad": player_id in registered_ids,
                            "observed_in_match": player_id in observed_ids,
                            "source_tournament_id": str(source_tournament_id),
                            "source_season_id": str(source_season_id),
                            "league": league,
                            "season": season_short,
                        }
                        for player_id in full_player_ids
                    ]
                ),
                "player_universe",
            )
            validate_season_alignment(
                universe_df.to_dict("records"),
                expected_source_season_id=source_season_id,
                expected_canonical_season=season_short,
            ).require()
            # D5: its own writer-lock span; the paid batch below runs unlocked.
            from scrapers.sofascore.writer_lock import scoped_bronze_writer_lock

            with scoped_bronze_writer_lock("players"):
                # #1367: every published table carries a publication receipt
                # (the replay validator fails closed on a table without one);
                # the universe write is the only _save_publication-shaped
                # call that used the bare writer path.
                upath = _save_publication(
                    scraper,
                    results,
                    df=universe_df,
                    table_name="sofascore_player_universe",
                    partition_cols=["league", "season"],
                    natural_keys=["league", "season", "player_id"],
                )
                results["tables"].append(upath)
                results["universe_players"] = len(universe_df)

            canonical_player_freshness = os.environ.get(
                "SOFASCORE_PLAYER_FRESHNESS_KEY", ""
            ).strip() or "week-" + datetime.now(timezone.utc).strftime("%G-W%V")
            fallback_player_freshness = canonical_player_freshness
            if force_replace and not offline_replay:
                fallback_player_freshness = f"repair-{capture_runtime.engine.run_id}"
            freshness_key = _planned_freshness_key(
                workload_plan,
                "player",
                fallback_player_freshness,
            )
            specs = [
                build_player_spec(
                    source_tournament_id=source_tournament_id,
                    source_season_id=source_season_id,
                    target_id=player_id,
                    endpoint=endpoint,
                    freshness_key=freshness_key,
                    paid_proxy=True,
                )
                for player_id in player_ids
                for endpoint in PLAYER_PATHS
            ]
            pending = endpoint_resume_plan(capture_runtime.manifest_store, specs)
            results["players_total"] = len(player_ids)
            results["registered_players"] = len(registered_ids)
            results["players_skipped_existing"] = sum(
                1 for player_id in player_ids if str(player_id) not in pending
            )
            if not offline_replay and not force_replace and not pending:
                results["traffic"] = {
                    "paid_proxy_bytes": 0,
                    "paid_proxy_mb": 0.0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "request_count": 0,
                    "cache_hit_rate": 1.0,
                    "endpoint_completeness": 1.0,
                }
                _write_results(output_path, results)
                return 0
            live_traffic = None
            if not offline_replay:
                from scrapers.sofascore.live_capture import (
                    capture_live_specs,
                )

                pending_specs = [
                    spec
                    for spec in specs
                    if spec.key.target_id in pending
                    and spec.key.endpoint in pending[spec.key.target_id]
                ]
                if workload_plan is None:
                    _, live_traffic = capture_live_specs(
                        capture_runtime,
                        pending_specs,
                        canonical_url=canonical_url,
                        scope=f"{league}:{season_short}",
                        entity=ENTITY_PLAYER_CAPTURE,
                        tolerate_schema_error=True,
                    )
                else:
                    from scrapers.sofascore.camoufox_capture import SofascoreBrowserHost
                    from scrapers.sofascore.workload_runtime import target_ids

                    traffic_parts = []
                    player_deadline = _scope_capture_limits().get("deadline")
                    with SofascoreBrowserHost():
                        for allocation in workload_allocations:
                            batch_ids = set(target_ids(allocation))
                            batch_specs = [
                                spec
                                for spec in pending_specs
                                if spec.key.target_id in batch_ids
                            ]
                            if not batch_specs:
                                continue
                            projected_batch_s = _projected_player_batch_seconds(
                                batch_specs, capture_runtime.engine
                            )
                            if (
                                player_deadline is not None
                                and time.time() + projected_batch_s
                                >= player_deadline - SCOPE_STOP_MARGIN_SECONDS
                            ):
                                _flush_manifest_store(capture_runtime.manifest_store)
                                raise RuntimeError(
                                    "player capture reached scope deadline before completion; "
                                    "saved raw and manifest for retry"
                                )
                            _, batch_traffic = capture_live_specs(
                                capture_runtime,
                                batch_specs,
                                canonical_url=canonical_url,
                                scope=f"{league}:{season_short}",
                                entity=ENTITY_PLAYER_CAPTURE,
                                tolerate_schema_error=True,
                                workload_plan=workload_plan,
                                allocation_id=allocation.allocation_id,
                                attempt_id=(
                                    os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "1")
                                    + ":"
                                    + allocation.allocation_id
                                ),
                            )
                            traffic_parts.append(batch_traffic)
                    # Any pending target absent from the plan can only be
                    # replayable raw. replay_player_specs below proves it;
                    # missing raw fails before another lease is requested.
                    live_traffic = _merge_live_traffic(traffic_parts)

            # Rebuild the complete weekly snapshot from exact raw after all
            # missing endpoints have been captured. Endpoint resume may have
            # fetched only a season-stat payload for a player whose profile
            # was already terminal; replaying all specs keeps the 95% profile
            # gate and both Bronze MERGEs partition-complete with zero network.
            replayed = replay_player_specs(capture_runtime, specs)
            # #1352: one broken player record is journaled and skipped, not a
            # league-wide failure; the 95% coverage gate below still applies.
            mismatched = []
            frames = materialize_player_datasets(
                scraper,
                replayed,
                league=league,
                season=season_short,
                rejected=mismatched,
            )
            replayed, held_records, rejected_rows = _hold_rejected_players(
                replayed, mismatched, league=league, season=season_short
            )
            profile_df = frames["player_profile"]
            season_df = frames["player_season_stats"]
            profile_ids = (
                set(profile_df["player_id"].astype(str))
                if not profile_df.empty
                else set()
            )
            merged_redirect_ids = _verified_merged_player_redirect_ids(
                capture_runtime, replayed
            )
            all_player_ids = {str(player_id) for player_id in player_ids}
            expected_profile_ids = (
                all_player_ids - merged_redirect_ids
                if merged_redirect_ids and (all_player_ids - merged_redirect_ids)
                else all_player_ids
            )
            deleted_404_ids = _verified_deleted_player_404_ids(replayed) & expected_profile_ids
            if deleted_404_ids:
                results["not_supported_player_profiles"] = len(deleted_404_ids)
            # For small rosters (< 20 players), one deleted HTTP-404 profile drops
            # coverage below 95%. Exclude at most one proven raw-backed 404 ID
            # while keeping at least one valid profile and leaving >= 20 rosters
            # governed purely by the 95% gate (mass-404 outages still fail closed).
            if (
                len(expected_profile_ids) < 20
                and 1 <= len(deleted_404_ids) <= max(1, int(0.05 * len(expected_profile_ids)))
                and len(expected_profile_ids - deleted_404_ids) >= 1
            ):
                expected_profile_ids = expected_profile_ids - deleted_404_ids
            validate_minimum_coverage(
                "player_profile",
                profile_ids,
                expected_profile_ids,
                threshold=0.95,
            ).require()
            if merged_redirect_ids:
                results["merged_player_redirects"] = len(merged_redirect_ids)
            for frame in (profile_df, season_df):
                if not frame.empty:
                    validate_season_alignment(
                        frame.to_dict("records"),
                        expected_source_season_id=source_season_id,
                        expected_canonical_season=season_short,
                    ).require()

            with scoped_bronze_writer_lock("players"):
                # #1367: publication receipts for every published table —
                # the replay validator fails closed on a receipt-less one.
                ppath = _save_publication(
                    scraper,
                    results,
                    df=profile_df,
                    table_name="sofascore_player_profile",
                    partition_cols=["league", "season"],
                    natural_keys=["league", "season", "player_id"],
                )
                results["tables"].append(ppath)
                results["rows"] = len(profile_df)
                results["profile_players"] = profile_df["player_id"].nunique()
                if not season_df.empty:
                    spath = _save_publication(
                        scraper,
                        results,
                        df=season_df,
                        table_name="sofascore_player_season_stats",
                        partition_cols=["league", "season"],
                        natural_keys=[
                            "league",
                            "season",
                            "player_id",
                            "unique_tournament_id",
                            "sofascore_season_id",
                        ],
                    )
                    results["tables"].append(spath)
                    results["season_stats_rows"] = len(season_df)
                    results["season_stats_players"] = season_df["player_id"].nunique()
            if rejected_rows:
                with scoped_bronze_writer_lock("rejected_rows"):
                    rjpath = _save_publication(
                        scraper,
                        results,
                        df=_rejected_rows_frame(
                            rejected_rows,
                            league=league,
                            season=season_short,
                            run_id=capture_runtime.engine.run_id,
                            phase="players",
                            parser_stage="player_materialize",
                        ),
                        table_name=_REJECTED_ROWS_TABLE,
                        partition_cols=["league", "season"],
                        natural_keys=_REJECTED_ROWS_NATURAL_KEY,
                    )
                    results["tables"].append(rjpath)
                results["rejected_rows"] = _rejected_rows_summary(rejected_rows)
                results["rejected_players"] = len(
                    {rejected.natural_key for rejected in rejected_rows}
                )

            finalize_materialized_results(capture_runtime, replayed)
            for record in held_records:
                capture_runtime.manifest_store.upsert(record)
            # A schema_error record is journaled above and replays from raw
            # after a parser fix; only retryable records mean lost work.
            remaining = _player_retryable_remaining(
                capture_runtime.manifest_store,
                specs,
                endpoint_resume_plan(capture_runtime.manifest_store, specs),
            )
            if remaining:
                raise RuntimeError(
                    "player manifest stayed nonterminal after successful "
                    "Bronze MERGEs: " + repr(remaining)
                )
            promote_repaired_results(
                capture_runtime,
                [
                    result
                    for result in replayed
                    if result.manifest.status != ManifestStatus.SCHEMA_ERROR
                ],
                canonical_freshness_key=canonical_player_freshness,
            )
            _flush_manifest_store(capture_runtime.manifest_store)
            results["traffic"] = _logical_capture_traffic(
                capture_runtime.engine,
                live_traffic,
            )
            results.update(_endpoint_closure(len(specs), len(rejected_rows)))
            completeness = results["endpoint_completeness"]
            results["traffic"]["endpoint_completeness"] = completeness
            results["traffic"]["player_universe_gaps"] = len(gaps)
            _write_results(output_path, results)
            return 0
    except ReplaceGuardError as exc:
        results["errors"].append(f"{REPLACE_GUARD_MARKER}: {exc}")
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        _write_results(output_path, results)
        return 3
    except Exception as exc:
        results["errors"].append(f"capture_engine: {exc}")
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        _write_results(output_path, results)
        return 1


def _capture_identity(league, season, source_tournament_id, source_season_id):
    """Retain already-resolved runner identity; never derive a release from time."""
    revision = os.environ.get("SOFASCORE_EVIDENCE_CODE_REVISION", "").strip()
    if os.environ.get("SOFASCORE_REFRESH_EVIDENCE_DIR") and (
        len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision)
    ):
        raise ValueError("enabled publication recorder requires a qualified code revision")
    return dict(
        dag_id=os.environ.get("AIRFLOW_CTX_DAG_ID", ""),
        run_id=os.environ.get("SOFASCORE_DAG_RUN_ID") or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", ""),
        code_revision=revision,
        logical_date=os.environ.get("AIRFLOW_CTX_EXECUTION_DATE", ""),
        started_at=datetime.now(timezone.utc).isoformat(),
        league=league, source_tournament_id=source_tournament_id,
        source_season_id=source_season_id, season=str(season),
        try_number=int(os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "1")),
    )


class _DeferredSeasonFieldsWriter:
    """In-memory sink capturing Bronze publications for multi-scope batch commits."""

    def __init__(self, sink: list[dict[str, Any]], catalog: str = "iceberg") -> None:
        self._sink = sink
        self.catalog = catalog

    def uses_pyiceberg(self, *, database: str, table: str) -> bool:
        from scrapers.sofascore.iceberg_writer import BRONZE_PYICEBERG_TABLES

        return database == "bronze" and table in BRONZE_PYICEBERG_TABLES

    def write_dataframe(
        self,
        df,
        database: str,
        table: str,
        partition_spec=None,
        mode: str = "append",
        add_metadata: bool = True,
        source: str | None = None,
        delete_filter: str | None = None,
        merge_keys=None,
        bulk_arrow: bool = False,
        *,
        replace_partitions=None,
        min_replace_ratio: float | None = None,
        replace_guard_key: str | None = None,
    ) -> str:
        if df is not None and not df.empty:
            self._sink.append(
                {
                    "df": df.copy(),
                    "database": database,
                    "table": table,
                    "partition_spec": list(partition_spec) if partition_spec else None,
                    "mode": mode,
                    "add_metadata": add_metadata,
                    "source": source,
                    "delete_filter": delete_filter,
                    "merge_keys": tuple(merge_keys) if merge_keys else None,
                    "bulk_arrow": bulk_arrow,
                    "replace_partitions": (
                        tuple(replace_partitions) if replace_partitions else None
                    ),
                    "min_replace_ratio": min_replace_ratio,
                    "replace_guard_key": replace_guard_key,
                }
            )
        return f"{self.catalog}.{database}.{table}"


def _save_publication(scraper, results, **kwargs):
    """Record the existing successful save return without another storage read."""
    location = scraper.save_to_iceberg(**kwargs)
    results.setdefault("publication_receipts", []).append(dict(
        table=kwargs["table_name"], rows=len(kwargs["df"]), location=location,
    ))
    return location


# #1367: normalized season-field datasets of a materialized partition. Each
# entry is (results counter / materialization attribute, bronze table,
# metadata entity, natural-key columns beyond the league/season partition).
# Publication order is stable; an empty dataset is a legitimate terminal
# answer and writes nothing.
_SEASON_FIELD_TABLES = (
    ("rounds_rows", "sofascore_rounds", "rounds", ("round_id",)),
    ("cup_trees_rows", "sofascore_cup_trees", "cup_trees",
     ("cup_tree_id", "node_id")),
    ("participants_rows", "sofascore_participants", "participants",
     ("team_id",)),
    ("referee_profile_rows", "sofascore_referee_profile", "referee_profile",
     ("requested_referee_id",)),
)


def _publish_normalized_season_fields(scraper, results, materialized) -> None:
    """Publish the non-empty #1367 season datasets inside the writer lock.

    A replace guard refusal of one season-field table (the source shrank its
    ``rounds`` list below 90% of the stored partition) keeps that partition
    untouched and skips only this table: the payload stays in raw for an
    owner-approved replay, the refusal is recorded in
    ``season_field_guard_rejects`` of the phase report, and the season commit
    continues so the match phase of the scope is not blocked forever.
    """

    import pandas as pd

    from scrapers.base.base_scraper import ReplaceGuardError

    for counter, table_name, entity, key_columns in _SEASON_FIELD_TABLES:
        rows = getattr(materialized, counter)
        if not rows:
            continue
        frame = scraper._add_metadata(pd.DataFrame(rows), entity)
        save_kwargs = {
            "natural_keys": ["league", "season", *key_columns],
        }
        if table_name == "sofascore_rounds":
            # The complete rounds payload also retires legacy numeric IDs when
            # a source slug becomes part of the identity (#1368).
            save_kwargs = {
                "replace_partitions": ["league", "season"],
                "min_replace_ratio": 0.9,
            }
        try:
            path = _save_publication(
                scraper, results,
                df=frame,
                table_name=table_name,
                partition_cols=["league", "season"],
                **save_kwargs,
            )
        except ReplaceGuardError as exc:
            reason = f"{REPLACE_GUARD_MARKER}: {exc}"
            logger.warning(
                "season field table %s kept unchanged, write skipped: %s",
                table_name, reason,
            )
            results.setdefault("season_field_guard_rejects", []).append(
                {"table": table_name, "rows": len(frame), "reason": reason}
            )
            continue
        results["tables"].append(path)
        results[counter] = len(frame)


def _write_results(path: str, payload: dict) -> None:
    """Persist runner results to disk for Airflow XCom pickup."""
    traffic = payload.get("traffic")
    if isinstance(traffic, dict):
        # #1357: Trino round-trips of this process (plan + capture).
        from scrapers.sofascore import trino_accounting

        traffic["trino_queries"] = trino_accounting.snapshot()
    identity = payload.get("evidence_identity")
    if isinstance(identity, dict):
        identity["finished_at"] = datetime.now(timezone.utc).isoformat()
        evidence_dir = os.environ.get("SOFASCORE_REFRESH_EVIDENCE_DIR", "").strip()
        if evidence_dir:
            from pathlib import Path
            from scrapers.sofascore.refresh_evidence import _digest, write_immutable

            # Preserve the physical attempt before the conventional result is
            # overwritten by a retry. The digest retains failed/partial saves.
            write_immutable(Path(evidence_dir) / "daily-tail" / _digest(identity)
                            / (_digest(payload) + ".json"), payload)
    try:
        _write_json_atomic(path, payload)
    except Exception as e:
        logger.warning("Could not write results to %s: %s", path, e)
    # Also dump to stdout so BashOperator XCom can capture it.
    try:
        print(json.dumps(payload, default=str))
    except Exception:
        pass
    # Residential-proxy traffic per-run log + ops persist (#789 Phase 2). One
    # grep-friendly "PROXY_TRAFFIC source=sofascore total=… MB" line + one row in
    # iceberg.ops.proxy_traffic_runs. Counts the tls REST path AND, since #879,
    # the Camoufox capture sessions (rx+tx) — still a slight lower bound (the
    # tls share counts response bodies only). Passive — never fails the run.
    traffic = payload.get("traffic")
    if isinstance(traffic, dict) and traffic:
        try:
            from utils.proxy_traffic import (
                log_traffic_summary,
                record_traffic_run,
                summarize_result_traffic,
            )

            summary = summarize_result_traffic("sofascore", traffic)
            if summary.get("total_mb") is None:
                # The capture engine reports paid lease bytes, not the
                # decoded-body counter this summary line totals, so UNKNOWN
                # is the normal answer for this producer, not an error.
                logger.info(
                    "PROXY_TRAFFIC source=sofascore total=UNKNOWN "
                    "(decoded-body bytes not reported; paid_proxy_bytes=%s)",
                    traffic.get("paid_proxy_bytes"),
                )
            else:
                log_traffic_summary(summary)
            from scrapers.sofascore.iceberg_writer import use_pyiceberg_bronze_writer

            if (
                use_pyiceberg_bronze_writer()
                and getattr(record_traffic_run, "__module__", "")
                == "utils.proxy_traffic"
            ):
                from scrapers.sofascore.iceberg_reads import (
                    record_sofascore_traffic_pyiceberg,
                )

                record_sofascore_traffic_pyiceberg(
                    summary,
                    dag_run_id=os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", ""),
                )
            else:
                record_traffic_run(
                    summary,
                    dag_run_id=os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", ""),
                )
        except Exception as e:  # noqa: BLE001 — logging must not fail the run
            logger.warning("proxy-traffic log failed: %s", e)


def _record_player_universe_gaps(results: dict, plan) -> None:
    """Keep the player-universe gaps of a published season visible (#1351).

    They no longer fail the season phase; only the player phase refuses a
    partial universe. The list goes to the phase report, the count to
    ``traffic`` so the scope-cycle result carries it.
    """

    gaps = list(plan.player_universe_evidence_gaps)
    results["player_universe_gaps"] = gaps
    results["traffic"]["player_universe_gaps"] = len(gaps)


def _run_season_capture_engine(
    leagues: List[str],
    season: int,
    output_path: str,
    *,
    force_replace: bool,
    entity: str,
    capture_runtime,
    offline_replay: bool,
    workload_plan=None,
    workload_allocations=(),
    season_fields: bool = False,
    deferred_writes: Optional[ list[dict[str, Any]] ] = None,
) -> int:
    """Materialize schedule/standings through the canonical raw manifest.

    Planning is network-free and follows only locally committed page-chain,
    participant, squad and event/referee evidence. An exact terminal plan is a
    zero-byte no-op. Offline replay validates every retained payload, performs
    the two incremental Bronze MERGEs, and only then finalizes deferred
    normalized manifest records.

    ``season_fields`` (#1368) narrows the plan to the four normalized season
    endpoints on the run's admission-day key: no schedule pages, no squads,
    no referee profiles, and a four-key terminal commit check instead of the
    full-season one.
    """
    from contextlib import ExitStack

    import pandas as pd

    from scrapers.base.base_scraper import ReplaceGuardError
    from scrapers.sofascore import SofaScoreScraper
    from scrapers.sofascore.pipeline import (
        finalize_materialized_results,
        promote_repaired_results,
    )
    from scrapers.sofascore.scraper import _season_label
    from scrapers.sofascore.season_pipeline import (
        initial_season_chunk,
        materialize_season_partition,
        plan_season_fields_partition,
        plan_season_partition,
        replay_season_specs,
    )

    from scrapers.sofascore.season_chunks import decode_season_chunk_unit, encode_season_chunk_unit
    from scrapers.sofascore.workload_runtime import target_ids

    lock_stack = ExitStack()
    league = leagues[0]
    canonical_season = _season_label(league, season)
    results = {
        "entity": entity,
        "tables": [],
        "schedule_rows": 0,
        "league_table_rows": 0,
        "rounds_rows": 0,
        "cup_trees_rows": 0,
        "participants_rows": 0,
        "referee_profile_rows": 0,
        "errors": [],
    }
    try:
        source_tournament_id, source_season_id = _source_context(
            league, season, canonical_season
        )
        results["evidence_identity"] = _capture_identity(
            league, canonical_season, source_tournament_id, source_season_id
        )
        freshness_key = _planned_freshness_key(
            workload_plan,
            "season",
            _season_fields_freshness_key(
                capture_runtime,
                force_replace=force_replace,
            )
            if season_fields
            else _season_freshness_key(
                capture_runtime,
                force_replace=force_replace,
                offline_replay=offline_replay,
            ),
        )
        event_freshness_key = _planned_freshness_key(
            workload_plan,
            "match",
            "final",
        )
        # One scope/freshness lock also covers different logical runs.
        # Re-read after acquisition: a cached pre-lock SELECT is not evidence
        # that another worker has not already paid for these pages.
        from scrapers.sofascore.manifest import preload_manifest_scope, refresh_manifest_scope
        if workload_plan is not None and not offline_replay:
            from scrapers.sofascore.writer_lock import season_capture_lock
            lock_stack.enter_context(season_capture_lock(
                source_tournament_id, source_season_id, freshness_key,
            ))
            refresh_manifest_scope(capture_runtime.manifest_store, source_tournament_id, source_season_id)
        else:
            preload_manifest_scope(capture_runtime.manifest_store, source_tournament_id, source_season_id)
        chunk = None
        if season_fields:
            # #1368: paid traffic must trace to a signed allocation bound to
            # THIS scope's identity — never a schedule chunk unit, and never
            # another partition's legacy pair.
            if workload_plan is not None and workload_allocations:
                if len(workload_allocations) != 1:
                    raise RuntimeError(
                        "season fields capture requires exactly one signed allocation"
                    )
                allocation = workload_allocations[0]
                if allocation.scope != "season":
                    raise RuntimeError(
                        "season fields allocation has an unexpected scope"
                    )
                unit, = target_ids(allocation)
                if decode_season_chunk_unit(unit) is not None:
                    raise RuntimeError(
                        "season fields allocation must not carry a schedule chunk unit"
                    )
                if unit != f"{source_tournament_id}:{source_season_id}":
                    raise RuntimeError(
                        "season fields allocation belongs to another scope"
                    )
        elif workload_plan is not None and workload_allocations:
            if len(workload_allocations) != 1:
                raise RuntimeError("season capture requires exactly one signed allocation")
            unit, = target_ids(workload_allocations[0])
            chunk = decode_season_chunk_unit(unit)
            if chunk is None:
                if unit != f"{source_tournament_id}:{source_season_id}":
                    raise RuntimeError("legacy season allocation belongs to another scope")
                chunk = initial_season_chunk(
                    source_tournament_id, source_season_id, freshness_key, max_pages=_season_max_pages(),
                )

        def build_fields_aware_plan():
            if season_fields:
                return plan_season_fields_partition(
                    capture_runtime.raw_store,
                    capture_runtime.manifest_store,
                    source_tournament_id=source_tournament_id,
                    source_season_id=source_season_id,
                    freshness_key=freshness_key,
                    paid_proxy=True,
                )
            return plan_season_partition(
                capture_runtime.raw_store,
                capture_runtime.manifest_store,
                source_tournament_id=source_tournament_id,
                source_season_id=source_season_id,
                freshness_key=freshness_key,
                event_freshness_key=event_freshness_key,
                paid_proxy=True,
                max_pages=_season_max_pages(),
                schedule_chunk=chunk,
            )

        plan = build_fields_aware_plan()
        chunk = getattr(plan, "schedule_chunk", chunk)
        results.update(
            {
                "source_tournament_id": source_tournament_id,
                "source_season_id": source_season_id,
                "freshness_key": freshness_key,
                "planned_endpoints": len(plan.specs),
                "pending_endpoints": len(plan.pending_keys),
                "schedule_events": len(plan.schedule_event_ids),
                "teams": len(plan.team_ids),
                "referees": len(plan.referee_ids),
            }
        )
        if plan.complete and not offline_replay and not force_replace:
            # The complete planner validates the entire stored page chain;
            # inspect its statuses without replaying or demoting manifests.
            if getattr(plan, "finished_event_ids", None) is not None:
                results["schedule_inventory"] = {
                    "verified": True,
                    "tournament_id": source_tournament_id,
                    "source_season_id": source_season_id,
                    "canonical_season": canonical_season,
                    "finished_matches": len(plan.finished_event_ids),
                    "schedule_events": len(plan.schedule_event_ids),
                }
            results["match_phase_ready"] = True
            results["full_complete"] = True
            results.update(_endpoint_closure(len(plan.specs), 0))
            results["endpoint_completeness"] = 1.0
            results["traffic"] = {
                "paid_proxy_bytes": 0,
                "paid_proxy_mb": 0.0,
                "browser_sessions": 0,
                "browser_navigations": 0,
                "request_count": 0,
                "cache_hit_rate": 1.0,
                "endpoint_completeness": 1.0,
            }
            _record_player_universe_gaps(results, plan)
            _write_results(output_path, results)
            return 0
        live_traffic = None
        if not offline_replay and plan.missing_raw_keys:
            if (
                not workload_allocations
                and _can_defer_optional_season_referees(
                    season_fields=season_fields,
                    offline_replay=offline_replay,
                    force_replace=force_replace,
                    workload_plan=workload_plan,
                    plan=plan,
                )
            ):
                deferred_keys = tuple(dict.fromkeys(plan.missing_raw_keys))
                logger.warning(
                    "season workload plan has no signed season allocation "
                    "(season was already complete on attempt 1); deferring %d "
                    "newly discovered optional referee_profile(s) and continuing "
                    "to match phase: %s",
                    len(deferred_keys),
                    ", ".join(key.stable_id() for key in deferred_keys),
                )
                return _finalize_deferred_season_referees(
                    plan=plan,
                    capture_runtime=capture_runtime,
                    results=results,
                    source_tournament_id=source_tournament_id,
                    source_season_id=source_season_id,
                    canonical_season=canonical_season,
                    output_path=output_path,
                    deferred_status="deferred_no_season_allocation",
                    error_type="NoSeasonAllocation",
                    error_message=(
                        "season workload plan has no signed season allocation for "
                        "newly discovered optional referee_profile(s)"
                    ),
                )
            if capture_runtime.engine.budget is None:
                raise RuntimeError(
                    "production paid tournament capture disabled: "
                    + _paid_capture_blocker(capture_runtime)
                )
            from scrapers.sofascore.live_capture import (
                capture_live_dynamic_specs,
            )

            canonical_url = _tournament_canonical_url(
                league,
                source_tournament_id,
            )

            def replan():
                return build_fields_aware_plan()

            if workload_plan is not None and len(workload_allocations) != 1:
                raise RuntimeError(
                    "missing season raw requires exactly one signed allocation"
                )
            allocation_kwargs = {}
            allocation_id = ""
            if workload_plan is not None:
                allocation = workload_allocations[0]
                allocation_id = allocation.allocation_id
                allocation_kwargs = {
                    "workload_plan": workload_plan,
                    "allocation_id": allocation_id,
                    "attempt_id": (
                        os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "1")
                        + ":"
                        + allocation_id
                    ),
                }
            try:
                _, plan, live_traffic = capture_live_dynamic_specs(
                    capture_runtime,
                    replan,
                    canonical_url=canonical_url,
                    scope=f"{league}:{canonical_season}",
                    entity="season_capture",
                    # #1368: a fields-only renewal has no optional endpoints at
                    # all; optionality belongs to the full season's referee
                    # profiles alone.
                    optional_schema_endpoints=(
                        frozenset()
                        if season_fields
                        else frozenset({"referee_profile"})
                    ),
                    **allocation_kwargs,
                )
            except Exception as exc:
                if (
                    _is_completed_season_allocation_rejection(exc, allocation_id)
                    and _can_defer_optional_season_referees(
                        season_fields=season_fields,
                        offline_replay=offline_replay,
                        force_replace=force_replace,
                        workload_plan=workload_plan,
                        plan=plan,
                    )
                ):
                    deferred_keys = tuple(dict.fromkeys(plan.missing_raw_keys))
                    logger.warning(
                        "season allocation %s already completed on earlier attempt; "
                        "deferring %d newly discovered optional referee_profile(s) "
                        "and continuing to match phase: %s",
                        allocation_id,
                        len(deferred_keys),
                        ", ".join(key.stable_id() for key in deferred_keys),
                    )
                    return _finalize_deferred_season_referees(
                        plan=plan,
                        capture_runtime=capture_runtime,
                        results=results,
                        source_tournament_id=source_tournament_id,
                        source_season_id=source_season_id,
                        canonical_season=canonical_season,
                        output_path=output_path,
                        deferred_status="deferred_allocation_complete",
                        error_type="AllocationAlreadyComplete",
                        error_message=str(exc),
                    )
                raise
            results.update(
                {
                    "planned_endpoints": len(plan.specs),
                    "pending_endpoints": len(plan.pending_keys),
                    "schedule_events": len(plan.schedule_event_ids),
                    "teams": len(plan.team_ids),
                    "referees": len(plan.referee_ids),
                }
            )

        if not getattr(plan, "schedule_chain_complete", True):
            dag_id = getattr(workload_plan, "dag_id", None) or os.environ.get(
                "AIRFLOW_CTX_DAG_ID", ""
            ).strip()
            if dag_id != "dag_backfill_sofascore_all_mens":
                raise RuntimeError(
                    "season schedule exceeds one chunk on a non-history lane"
                )
            # Retained normalized pages remain deferred until the entire
            # season can pass its existing atomic Bronze publication path.
            # Replay only available raw to repair a crash before manifest;
            # this never requests a page outside the signed portion.
            unavailable = set(plan.missing_raw_keys) | set(plan.deferred_schedule_keys)
            retained = [spec for spec in plan.specs if spec.key not in unavailable]
            repaired = replay_season_specs(capture_runtime.engine, retained)
            retained_by_key = {spec.key: spec for spec in retained}
            for result in repaired:
                record = result.manifest
                spec = retained_by_key[record.key]
                # #1367: referee_profile is a normalized endpoint now; the
                # endpoint name, not spec.raw_only, identifies the optional
                # schema-refused profile whose raw must stay replayable.
                rejected_referee = (
                    spec.key.endpoint == "referee_profile"
                    and record.status.value == "schema_error"
                    and record.error_type in {"SchemaValidationError", "RawPayloadSchemaError"}
                )
                if rejected_referee:
                    raw = result.raw
                    if (raw is None or raw.target != spec.raw_target
                            or raw.content_hash != record.raw_content_hash
                            or raw.blob_key != record.raw_blob_key
                            or not 200 <= raw.http_status < 300 or raw.http_status == 204):
                        raise RuntimeError("season chunk rejected referee has invalid raw lineage")
                if not record.is_terminal and not (
                    record.status.value == "retryable_failure"
                    and record.error_type == "DeferredMaterialization"
                    and result.raw is not None
                ) and not rejected_referee:
                    raise RuntimeError("season chunk raw replay has an unresolved endpoint")
            _flush_manifest_store(capture_runtime.manifest_store)
            # Never report healthy progress after a capture stopped inside
            # its own paid range (including byte exhaustion).
            frontier = dict(zip(("last", "next"), plan.schedule_frontier))
            for direction in ("last", "next"):
                start, stop = getattr(chunk, direction)
                value = frontier[direction]
                if stop > start and value is not None and value < stop:
                    raise RuntimeError("season chunk stopped before its signed boundary")
            results["partial"] = {
                "kind": "season_schedule_continuation",
                "stop_reason": "schedule_chunk_complete",
                "raw_manifest_committed": True,
                "chunk_unit": encode_season_chunk_unit(chunk),
                "continuation": frontier,
            }
            results["manifest_committed"] = False
            results["endpoint_completeness"] = 0.0
            results["traffic"] = _logical_capture_traffic(capture_runtime.engine, live_traffic)
            results["traffic"]["endpoint_completeness"] = 0.0
            _write_results(output_path, results)
            return 0

        replayed = replay_season_specs(
            capture_runtime.engine,
            plan.specs,
        )
        materialized = materialize_season_partition(
            plan,
            replayed,
            canonical_league=league,
            canonical_season=canonical_season,
        )
        if not materialized.match_phase_ready:
            raise RuntimeError(
                "offline season replay did not cover every required endpoint"
            )

        from contextlib import nullcontext
        from scrapers.sofascore.writer_lock import scoped_bronze_writer_lock

        use_deferred = bool(season_fields and deferred_writes is not None)
        lock_ctx = nullcontext() if use_deferred else scoped_bronze_writer_lock("season")

        # D5: both MERGEs under one writer-lock span; the manifest stays outside.
        with SofaScoreScraper(
            leagues=[league], seasons=[season]
        ) as scraper, lock_ctx:
            if use_deferred:
                scraper._iceberg_writer = _DeferredSeasonFieldsWriter(
                    deferred_writes,
                    catalog=getattr(scraper._iceberg_writer, "catalog", "iceberg"),
                )
            # The season endpoints are one atomic logical capture. Even a
            # compatibility ``--entity schedule``/``league_table`` invocation
            # publishes both normalized datasets before their shared manifest
            # is finalized; otherwise one endpoint could be marked complete
            # without its Bronze MERGE.
            if materialized.schedule_rows:
                schedule_df = scraper._add_metadata(
                    pd.DataFrame(materialized.schedule_rows), "schedule"
                )
                path = _save_publication(scraper, results,
                    df=schedule_df,
                    table_name="sofascore_schedule",
                    partition_cols=["league", "season"],
                    natural_keys=["league", "season", "game_id"],
                )
                results["tables"].append(path)
                results["schedule_rows"] = len(schedule_df)
            if materialized.standings_rows:
                standings_df = scraper._add_metadata(
                    pd.DataFrame(materialized.standings_rows), "league_table"
                )
                path = _save_publication(scraper, results,
                    df=standings_df,
                    table_name="sofascore_league_table",
                    partition_cols=["league", "season"],
                    natural_keys=["league", "season", "group", "team_id"],
                )
                results["tables"].append(path)
                results["league_table_rows"] = len(standings_df)

            # #1367: the normalized season fields join the same atomic
            # publication span before finalize; an empty dataset is a
            # legitimate terminal answer and writes nothing.
            _publish_normalized_season_fields(scraper, results, materialized)

        # This must be the last state mutation. If either MERGE above fails,
        # normalized endpoints remain replayable and no network retry is needed.
        finalize_materialized_results(capture_runtime, replayed)
        committed = build_fields_aware_plan()
        # `match_phase_ready`, not `complete`: a referee profile is an
        # attribute of the match, discovered from event pages and captured on
        # a later run, so one still pending is not a failed season commit.
        # #1368: a fields-only run has no referee profiles, so its commit
        # check is the strict four-key `complete`.
        if not (committed.complete if season_fields else committed.match_phase_ready):
            raise RuntimeError(
                "season manifest stayed nonterminal after successful Bronze MERGEs"
            )
        if committed.pending_keys and not season_fields:
            logger.warning(
                "season committed with %d referee profile(s) still pending: %s",
                len(committed.pending_keys),
                ", ".join(key.stable_id() for key in committed.pending_keys),
            )
        promote_repaired_results(
            capture_runtime,
            [
                result for result in replayed
                if not (
                    result.manifest.key.endpoint == "referee_profile"
                    and not result.manifest.is_terminal
                )
            ],
            # #1368: a fields run promotes under its own admission-day key;
            # a non-repair capture is validated and left in place, so this
            # stays an identity operation for the ordinary renewal, and a
            # force-replace capture promotes to a fresh non-repair key.
            canonical_freshness_key=(
                (
                    freshness_key
                    if not freshness_key.startswith("repair-")
                    else _season_fields_freshness_key(
                        capture_runtime, force_replace=False
                    )
                )
                if season_fields
                else _season_freshness_key(
                    capture_runtime,
                    force_replace=False,
                    offline_replay=offline_replay,
                )
            ),
        )
        _flush_manifest_store(capture_runtime.manifest_store)
        closure, optional_errors = _season_committed_closure(
            committed,
            replayed,
            capture_runtime.manifest_store,
        )
        results["manifest_committed"] = True
        results["pending_endpoints"] = len(dict.fromkeys(committed.pending_keys))
        results["match_phase_ready"] = committed.match_phase_ready
        results["full_complete"] = committed.complete
        results.update(closure)
        results["optional_endpoint_errors"] = optional_errors
        # #1368: a fields-only run owns no schedule evidence and must not
        # publish an inventory that consumers could read as "this season has
        # no finished matches".
        if not season_fields:
            results["schedule_inventory"] = {
                "verified": True,
                "tournament_id": source_tournament_id,
                "source_season_id": source_season_id,
                "canonical_season": canonical_season,
                "finished_matches": sum(
                    row.get("status_type") == "finished"
                    for row in materialized.schedule_rows
                ),
                "schedule_events": len(materialized.schedule_rows),
            }
        results["traffic"] = _logical_capture_traffic(
            capture_runtime.engine,
            live_traffic,
        )
        results["traffic"]["endpoint_completeness"] = results["endpoint_completeness"]
        _record_player_universe_gaps(results, committed)
        _write_results(output_path, results)
        return 0
    except ReplaceGuardError as exc:
        results["errors"].append(f"{REPLACE_GUARD_MARKER}: {exc}")
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        _write_results(output_path, results)
        return 3
    except Exception as exc:
        logger.error("season capture engine failed: %s", exc, exc_info=True)
        results["errors"].append(f"capture_engine: {exc}")
        results["traffic"] = capture_runtime.engine.metrics.snapshot()
        _write_results(output_path, results)
        return 1
    finally:
        lock_stack.close()


def _run_legacy(
    leagues: List[str],
    season: int,
    output_path: str,
    *,
    capture_runtime,
    workload_plan,
    workload_allocations=(),
    force_replace: bool = False,
    entity: str = "all",
    offline_replay: bool = False,
    deferred_writes: Optional[list[dict[str, Any]]] = None,
) -> int:
    """Run schedule/standings through the canonical raw-first engine."""
    return _run_season_capture_engine(
        leagues,
        season,
        output_path,
        force_replace=force_replace,
        entity=entity,
        capture_runtime=capture_runtime,
        offline_replay=offline_replay,
        workload_plan=workload_plan,
        workload_allocations=workload_allocations,
        season_fields=entity == ENTITY_SEASON_FIELDS,
        deferred_writes=deferred_writes,
    )


def _load_runtime_workload_plan(
    path: Optional[str],
    *,
    entity: str,
    league: str,
    season,
    offline_replay: bool,
):
    """Verify the immutable phase plan before a paid runtime can be built."""

    if offline_replay:
        return None, ()
    airflow_dag_id = os.environ.get("AIRFLOW_CTX_DAG_ID", "").strip()
    production = airflow_dag_id in {
        "dag_ingest_sofascore",
        "dag_backfill_sofascore_all_mens",
        # The refresh lane runs the same paid match phase and was missing here,
        # so a broken plan hand-off would have fallen back to an unplanned
        # capture instead of failing closed (Sol round 12, finding 3).
        "dag_refresh_sofascore_all_mens",
        # The players lane buys player profiles under its own dag and must
        # fail closed the same way (#1374).
        "dag_players_sofascore_all_mens",
    }
    if not path:
        if production:
            raise RuntimeError("production SofaScore capture requires --workload-plan")
        return None, ()
    from scrapers.sofascore.scraper import _season_label
    from scrapers.sofascore.workload_runtime import (
        allocations_for_partition,
        load_plan,
        order_allocations,
    )

    plan = load_plan(path)
    expected_dag_id = airflow_dag_id or "dag_ingest_sofascore"
    if plan.dag_id != expected_dag_id:
        raise RuntimeError(
            f"workload plan dag_id={plan.dag_id!r} does not match {expected_dag_id!r}"
        )
    # SOFASCORE_RUN_ID is the logical run a scope cycle planned under; it may
    # narrow one Airflow DagRun to a single scope (history lane, batch > 1).
    base_run_id = (
        os.environ.get("SOFASCORE_RUN_ID")
        or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID")
        or ""
    ).strip()
    if base_run_id and plan.run_id not in {
        f"{base_run_id}::season",
        f"{base_run_id}::season_fields",
        f"{base_run_id}::targets",
        f"{base_run_id}::players",
    }:
        raise RuntimeError("workload plan belongs to another logical run")
    scope = (
        "match"
        if entity
        in {
            ENTITY_MATCH_CAPTURE,
            ENTITY_PLAYER_RATINGS,
            ENTITY_SHOTMAP,
            ENTITY_EVENT_PLAYER_STATS,
            ENTITY_MATCH_STATS,
        }
        else "player"
        if entity == ENTITY_PLAYER_CAPTURE
        else "season"
    )
    expected_phase = (
        "season_fields"
        if entity == ENTITY_SEASON_FIELDS
        else "season"
        if scope == "season"
        else "players"
        if scope == "player"
        else "targets"
    )
    if not plan.run_id.endswith(f"::{expected_phase}"):
        raise RuntimeError(f"{scope} capture received the wrong workload-plan phase")
    canonical_season = _season_label(league, season)
    allocations = allocations_for_partition(
        plan,
        league=league,
        canonical_season=canonical_season,
        scope=scope,
    )
    if scope == "match":
        # #1359: nearest deadlines first when the plan carries an order.
        allocations = order_allocations(allocations, path)
    return plan, allocations


def main(argv=None, *, manifest_store=None, deferred_writes=None):
    parser = _StrictArgumentParser(description="Run SofaScore scraper")
    parser.add_argument(
        "--entity",
        type=str,
        default="all",
        help=(
            "Which entity to scrape. One of: schedule, league_table, "
            "player_ratings, all (default: all -> schedule + league_table). "
            "Compatibility aliases use the same raw-first capture engine."
        ),
    )
    parser.add_argument(
        "--leagues",
        type=str,
        default="ENG-Premier League",
        help="Comma-separated list of leagues",
    )
    # Keep legacy --league alias (singular) for player_ratings clarity.
    parser.add_argument(
        "--league",
        type=str,
        default=None,
        help="Single league override (used for player_ratings)",
    )
    season_args = parser.add_mutually_exclusive_group()
    season_args.add_argument(
        "--season",
        type=str,
        default="2024",
        help="Start year or registry alias (2024, 2526, 2025/26, named)",
    )
    season_args.add_argument(
        "--canonical-season",
        help="Exact canonical season from the scope plan; never a start year.",
    )
    parser.add_argument(
        "--allow-inactive-season",
        action="store_true",
        help="Backfill-only: resolve an explicit historical/named registry season.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Smoke-test cap: max number of matches to fetch ratings for",
    )
    parser.add_argument(
        "--output",
        type=str,
        default="/tmp/sofascore_result.json",
        help="Output file for results",
    )
    parser.add_argument(
        "--offline-replay",
        action="store_true",
        help="Disable source access and rebuild only from committed raw JSON.",
    )
    parser.add_argument(
        "--raw-store-uri",
        default=None,
        help="Override SOFASCORE_RAW_STORE_URI for capture/replay.",
    )
    parser.add_argument(
        "--manifest-backend",
        choices=("pyiceberg", "trino", "json"),
        default=(
            os.environ.get("SOFASCORE_MANIFEST_BACKEND", "").strip().lower()
            or "trino"
        ),
        help=(
            "Canonical endpoint manifest backend. Production CLI/backfill "
            "defaults to the shared Trino/Iceberg manifest; JSON is only for "
            "explicit offline fixture replay."
        ),
    )
    parser.add_argument(
        "--workload-plan",
        default=None,
        help="HMAC-signed immutable workload plan prepared for this DagRun phase.",
    )
    parser.add_argument(
        "--force-replace",
        action="store_true",
        help="Re-capture source endpoints even when their manifest state is "
        "terminal; writes remain incremental natural-key merges.",
    )
    try:
        args = parser.parse_args(argv)
    except _ArgparseError as exc:
        logger.error("Invalid CLI arguments: %s — failing hard (not a fallback)", exc)
        return 1

    if args.manifest_backend == "json" and not args.offline_replay:
        logger.error(
            "JSON SofaScore manifest is restricted to explicit offline replay; "
            "live/paid capture requires the canonical Trino/Iceberg manifest"
        )
        return 1

    season_token = (
        args.canonical_season if args.canonical_season is not None else args.season
    ).strip()
    if (
        args.canonical_season is None
        and season_token.isdigit()
        and 1900 <= int(season_token) <= 2098
    ):
        # Preserve the established CLI meaning: 2021 is the 2021/22 start
        # year for split-year leagues, while registry aliases such as 2526
        # and named seasons remain exact strings.
        args.season = int(season_token)
    else:
        args.season = season_token

    if args.league:
        leagues = [args.league]
    else:
        leagues = [league.strip() for league in args.leagues.split(",")]

    # Fail before Trino/source/proxy access for every CLI alias.  The registry
    # can discover any football competition, but capture is restricted to an
    # enabled, evidenced, operator-approved adult men's tournament.
    try:
        from scrapers.sofascore.catalog import SofaScoreCatalog

        catalog = SofaScoreCatalog.load()
        denied = []
        for league in leagues:
            tournament = catalog.competition(league)
            if not tournament.capture_allowed:
                denied.append(
                    f"{league}: enabled={tournament.enabled}; "
                    + "; ".join(tournament.activation_eligibility.reasons)
                )
        if denied:
            raise ValueError(" | ".join(denied))
    except Exception as exc:
        logger.error("SofaScore activation guard denied capture: %s", exc)
        _write_results(
            args.output,
            {
                "entity": args.entity,
                "tables": [],
                "errors": [f"activation_guard: {exc}"],
                "traffic": {
                    "paid_proxy_bytes": 0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "requests": 0,
                    # Failed closed before any capture: provably no source
                    # request (#1351 — the quarantine streak reads this).
                    "source_request_count": 0,
                },
            },
        )
        return 1

    if len(leagues) != 1:
        error = (
            "capture requires exactly one registry competition per logical "
            f"task; received {leagues!r}"
        )
        logger.error(error)
        _write_results(
            args.output,
            {
                "entity": args.entity,
                "tables": [],
                "errors": [f"competition_scope: {error}"],
                "traffic": {
                    "paid_proxy_bytes": 0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "requests": 0,
                    # Failed closed before any capture: provably no source
                    # request (#1351 — the quarantine streak reads this).
                    "source_request_count": 0,
                },
            },
        )
        return 1

    # #920 bridge (generalized Phase 3: any single_year tournament):
    # tournaments must never inherit the club-formula season (July 2026 ->
    # 2025) — the sid resolve would no-op every daily run while the
    # tournament is live. Every DAG task is already single-competition.
    from utils.medallion_config import (
        get_active_season,
        is_single_year_competition,
    )

    _is_tournament = is_single_year_competition(leagues[0])
    if (
        _is_tournament
        and not args.allow_inactive_season
        and args.canonical_season is None
    ):
        _t_league = leagues[0]
        _t_season = get_active_season(_t_league)
        if _t_season is None:
            logger.warning(
                "%s is out of its tournament window — nothing to scrape; exiting 0.",
                _t_league,
            )
            _write_results(
                args.output,
                {
                    "entity": args.entity,
                    "tables": [],
                    "errors": [],
                    "skipped": "out_of_window",
                },
            )
            return 0
        elif str(args.season).strip().isdigit() and int(args.season) != int(_t_season):
            logger.info(
                "%s: overriding --season %s -> %s (active "
                "single_year season, #920 bridge).",
                _t_league,
                args.season,
                _t_season,
            )
            args.season = _t_season

    entity = args.entity.lower()
    if entity not in VALID_ENTITIES and entity != "all":
        logger.error(
            "Invalid --entity %s. Must be one of %s or 'all'.",
            entity,
            sorted(VALID_ENTITIES),
        )
        return 1

    logger.info(
        "Starting SofaScore scraper: entity=%s leagues=%s season=%s limit=%s",
        entity,
        leagues,
        args.season,
        args.limit,
    )

    try:
        if args.canonical_season is not None:
            from scrapers.sofascore.scraper import _season_label

            normalized = _season_label(leagues[0], args.season)
            if not args.season or normalized != args.season:
                raise ValueError(
                    f"canonical season {args.season!r} normalizes to {normalized!r}"
                )
        workload_plan, workload_allocations = _load_runtime_workload_plan(
            args.workload_plan,
            entity=entity,
            league=leagues[0],
            season=args.season,
            offline_replay=args.offline_replay,
        )
        workload_classes = {
            allocation.workload_class for allocation in workload_allocations
        }
        if workload_plan is not None and args.limit:
            raise RuntimeError(
                "signed production plans cannot be truncated with --limit"
            )
        if len(workload_classes) > 1:
            raise RuntimeError("one runner task cannot mix measured workload classes")
        workload_class = next(iter(workload_classes), None)
    except Exception as exc:
        logger.error("SofaScore workload plan failed closed: %s", exc)
        _write_results(
            args.output,
            {
                "entity": entity,
                "tables": [],
                "errors": [f"workload_plan: {exc}"],
                "traffic": {
                    "paid_proxy_bytes": 0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "requests": 0,
                    # Failed closed before any capture: provably no source
                    # request (#1351 — the quarantine streak reads this).
                    "source_request_count": 0,
                },
            },
        )
        return 1

    try:
        from scrapers.sofascore.pipeline import build_capture_runtime

        capture_runtime = build_capture_runtime(
            run_id=(
                os.environ.get("SOFASCORE_RUN_ID")
                or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID")
                or f"manual-{os.getpid()}"
            ),
            task_id=(os.environ.get("AIRFLOW_CTX_TASK_ID") or f"cli-{entity}"),
            raw_store_uri=args.raw_store_uri,
            manifest_backend=args.manifest_backend,
            workload_class=workload_class,
            **({"manifest_store": manifest_store} if manifest_store is not None else {}),
        )
    except Exception as exc:
        logger.error("SofaScore capture runtime failed closed: %s", exc)
        _write_results(
            args.output,
            {
                "entity": entity,
                "tables": [],
                "errors": [f"capture_runtime: {exc}"],
                "traffic": {
                    "paid_proxy_bytes": 0,
                    "browser_sessions": 0,
                    "browser_navigations": 0,
                    "requests": 0,
                    # Failed closed before any capture: provably no source
                    # request (#1351 — the quarantine streak reads this).
                    "source_request_count": 0,
                },
            },
        )
        return 1

    try:
        if entity in {
            ENTITY_MATCH_CAPTURE,
            ENTITY_PLAYER_RATINGS,
            ENTITY_SHOTMAP,
            ENTITY_EVENT_PLAYER_STATS,
            ENTITY_MATCH_STATS,
        }:
            if entity != ENTITY_MATCH_CAPTURE:
                logger.info(
                    "Legacy entity %s is an alias of the unified match_capture engine",
                    entity,
                )
            return _run_match_capture(
                leagues=leagues,
                season=args.season,
                limit=args.limit,
                output_path=args.output,
                force_replace=args.force_replace,
                capture_runtime=capture_runtime,
                offline_replay=args.offline_replay,
                workload_plan=workload_plan,
                workload_allocations=workload_allocations,
            )

        if entity == ENTITY_PLAYER_CAPTURE:
            return _run_player_capture(
                leagues=leagues,
                season=args.season,
                limit=args.limit,
                output_path=args.output,
                force_replace=args.force_replace,
                capture_runtime=capture_runtime,
                offline_replay=args.offline_replay,
                workload_plan=workload_plan,
                workload_allocations=workload_allocations,
            )

        # Default: canonical season schedule+standings flow.
        return _run_legacy(
            leagues=leagues,
            season=args.season,
            output_path=args.output,
            force_replace=args.force_replace,
            entity=entity,
            capture_runtime=capture_runtime,
            offline_replay=args.offline_replay,
            workload_plan=workload_plan,
            workload_allocations=workload_allocations,
            deferred_writes=deferred_writes,
        )
    finally:
        # Runners flush at their success boundaries; this covers every early
        # return and error path so no buffered observation outlives the task.
        try:
            _flush_manifest_store(capture_runtime.manifest_store)
        finally:
            # #1357: an error path writes its report before this last flush;
            # restamp the counter so that flush's statements are included.
            _restamp_trino_queries(args.output)


if __name__ == "__main__":
    sys.exit(main())
