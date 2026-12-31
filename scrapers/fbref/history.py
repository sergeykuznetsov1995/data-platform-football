"""Durable newest-year-first history campaign; no source requests here."""

from __future__ import annotations

from collections import Counter
import json
import math

from scrapers.fbref.daily_report import adult_competition, season_token
from scrapers.fbref.page_document import PAGE_DOCUMENT_VERSION
from scrapers.fbref.typed_bronze import TYPED_BRONZE_PARSER_VERSION
from scrapers.fbref.discovery import DISCOVERY_PARSER_VERSION
from scrapers.fbref.control.store import _fetchall, _fetchone, _FRONTIER_SCOPE_CTE

CAMPAIGN_ID = "adult-men-2026-v1"
FIRST_YEAR = 2026
LAST_PRIORITY_YEAR = 2017
HISTORY_PRIORITY_TIER_1_COMPETITIONS = ("9", "12", "11", "20", "13", "8", "19")
HISTORY_PRIORITY_TIER_2_COMPETITIONS = (
    "10",
    "23",
    "32",
    "22",
    "24",
    "21",
    "26",
    "37",
    "40",
)
HISTORY_SLICE_SECONDS = 20 * 60
HISTORY_PAGE_SECONDS_FLOOR = 180
HISTORY_BATCH_SECONDS_FLOOR = 4 * 60
HISTORY_BATCH_COLD_START_CAP_SECONDS = 30 * 60
HISTORY_SETUP_SECONDS = 10 * 60
HISTORY_PAGE_KINDS = (
    "season",
    "season_stats",
    "schedule",
    "standings",
    "squad",
    "match",
)


def covered_superseded_alias(season, seasons, catalogs):
    """Fold only a parked duplicate tied to a proven catalog alias."""
    if "#superseded:" not in str(season.get("canonical_url", "")):
        return False
    cid = str(season["competition_id"])
    canonical = (catalogs.get(cid) or {}).get("aliases", {}).get(season["season_id"])
    if canonical is None or canonical == season["season_id"]:
        return False
    return any(
        str(row["competition_id"]) == cid
        and row["season_id"] == canonical
        and row.get("present")
        and row.get("lifecycle_state") == "present"
        and "#superseded:" not in str(row.get("canonical_url", ""))
        for row in seasons
    )


def campaign_rows(competitions, seasons, catalogs=None):
    """Include all adults, even inactive tournaments and unavailable editions."""
    catalogs = catalogs or {}
    adults = {
        str(row["competition_id"]): row
        for row in competitions
        if adult_competition(row)
    }
    rows = []
    present = set()
    for season in seasons:
        cid = str(season["competition_id"])
        token = season_token(season["season_id"])
        if (
            cid not in adults
            or token is None
            or covered_superseded_alias(season, seasons, catalogs)
        ):
            continue
        year = int(token[:4])
        if year > FIRST_YEAR:
            continue
        present.add((cid, year))
        unavailable = (
            not season.get("present")
            or season.get("lifecycle_state") != "present"
            or "#superseded:" in str(season.get("canonical_url", ""))
        )
        state = (
            "missing"
            if unavailable
            else "current_owned"
            if season.get("is_current")
            and not (
                (adults[cid].get("metadata") or {}).get("current_scope_lifecycle")
                == "discontinued"
                and (adults[cid].get("metadata") or {}).get("current_scope_reason")
            )
            else "pending"
        )
        rows.append(
            {
                **season,
                "year": year,
                "state": state,
                "direct_match_only": (season.get("metadata") or {}).get(
                    "direct_match_only"
                )
                is True,
            }
        )
    for cid in adults:
        for year in range(FIRST_YEAR, LAST_PRIORITY_YEAR - 1, -1):
            if (cid, year) not in present:
                metadata = adults[cid].get("metadata") or {}
                first = season_token(metadata.get("first_season"))
                last = season_token(metadata.get("last_season"))
                outside_source_range = (
                    first is not None and year < int(first[:4])
                ) or (
                    last is not None
                    and year > int(last[:4])
                    and metadata.get("current_scope_lifecycle") == "discontinued"
                )
                catalog = catalogs.get(cid)
                catalog_years = {
                    int(token[:4])
                    for edition in (catalog or {}).get("editions", [])
                    if (token := season_token(edition)) is not None
                }
                catalog_absence = catalog is not None and year not in catalog_years
                rows.append(
                    {
                        "competition_id": cid,
                        "season_id": f"missing:{year}",
                        "canonical_url": None,
                        "year": year,
                        "state": "unavailable"
                        if outside_source_range or catalog_absence
                        else "missing",
                        "catalog_snapshot_id": None
                        if catalog is None
                        else catalog.get("snapshot_id"),
                    }
                )
    return sorted(
        rows,
        key=lambda row: (-row["year"], str(row["competition_id"]), row["season_id"]),
    )


def progress_by_year(rows):
    result = {}
    for row in rows:
        counts = result.setdefault(str(row["year"]), Counter())
        counts[row["state"]] += 1
    return {year: dict(counts) for year, counts in sorted(result.items(), reverse=True)}


class HistoryCampaign:
    def __init__(self, control):
        self.control = control

    def reconcile(self, *, only_in_progress: bool = False):
        """DB checkpoint derives completion from all canonical/provenance scope."""
        if only_in_progress:
            with self.control._transaction() as cursor:
                self.control._lock_publication_writer_fence(cursor, "fbref")
                scope_cte_fn = getattr(self.control, "_full_frontier_scope_cte", None)
                full_scope_cte = (
                    scope_cte_fn(cursor)
                    if callable(scope_cte_fn)
                    else _FRONTIER_SCOPE_CTE
                )
                cursor.execute(
                    full_scope_cte
                    + """
                    , health AS (
                      SELECT campaign.competition_id,campaign.season_id,
                        count(DISTINCT frontier.target_id) AS discovered,
                        count(DISTINCT frontier.target_id) FILTER (WHERE
                          NOT (frontier.state = 'quarantined'
                               AND frontier.last_error_class = 'RedirectUnresolved')
                          AND (frontier.state <> 'fetched' OR frontier.last_content_hash IS NULL
                          OR NOT EXISTS (
                            SELECT 1 FROM fbref_control.fetch_attempt attempt
                            JOIN fbref_control.observation_processing observed
                              ON observed.logical_refresh_id=attempt.logical_refresh_id
                            WHERE attempt.target_id=frontier.target_id
                              AND attempt.content_hash=frontier.last_content_hash
                              AND attempt.status='succeeded'
                              AND observed.parser_version=%s AND observed.typed_parser_version=%s
                              AND observed.stateful_parser_version=%s
                              AND observed.status='succeeded' AND observed.generic_status='succeeded'
                              AND observed.typed_status IN ('succeeded','skipped')
                              AND observed.stateful_status IN ('succeeded','skipped')
                              AND observed.validation_status='succeeded'
                          ))) AS remaining,
                        bool_or(frontier.page_kind='season' OR (campaign.direct_match_only AND frontier.page_kind='match')) AS root_seen
                      FROM fbref_control.history_campaign_season campaign
                      LEFT JOIN canonical_scope scope ON scope.competition_id=campaign.competition_id
                        AND scope.season_id=campaign.season_id AND scope.source='fbref'
                      LEFT JOIN fbref_control.page_frontier frontier ON frontier.target_id=scope.target_id
                        AND frontier.page_kind=ANY(%s)
                        AND strpos(frontier.canonical_url,'#superseded:')=0
                      WHERE campaign.campaign_id=%s AND campaign.state IN ('in_progress','pending')
                      GROUP BY campaign.competition_id,campaign.season_id
                    )
                    UPDATE fbref_control.history_campaign_season campaign
                    SET state=CASE WHEN health.discovered>0 AND health.root_seen AND health.remaining=0
                                   THEN 'closed' WHEN health.discovered>0 THEN 'in_progress' ELSE 'pending' END,
                        discovered=health.discovered,remaining=health.remaining,
                        updated_at=clock_timestamp()
                    FROM health WHERE campaign.campaign_id=%s
                      AND campaign.competition_id=health.competition_id AND campaign.season_id=health.season_id
                """,
                    (
                        PAGE_DOCUMENT_VERSION,
                        TYPED_BRONZE_PARSER_VERSION,
                        DISCOVERY_PARSER_VERSION,
                        list(HISTORY_PAGE_KINDS),
                        CAMPAIGN_ID,
                        CAMPAIGN_ID,
                    ),
                )
            return self.summary()
        with self.control._transaction() as cursor:
            # Same writer fence as source lock acquisition. No external I/O.
            self.control._lock_publication_writer_fence(cursor, "fbref")
            cursor.execute(
                "SELECT * FROM fbref_control.competition_registry WHERE source='fbref'"
            )
            competitions = _fetchall(cursor)
            cursor.execute(
                "SELECT * FROM fbref_control.season_registry WHERE source='fbref'"
            )
            seasons = _fetchall(cursor)
            cursor.execute(
                """
                SELECT DISTINCT ON (snapshot.metadata->>'competition_id')
                    snapshot.metadata->>'competition_id' AS competition_id,
                    snapshot.snapshot_id,
                    (SELECT coalesce(jsonb_object_agg(alias.alias,alias.season_id),'{}'::jsonb)
                     FROM fbref_control.season_alias alias
                     WHERE alias.source=snapshot.source
                       AND alias.competition_id=snapshot.metadata->>'competition_id'
                       AND alias.last_snapshot_id=snapshot.snapshot_id
                       AND alias.alias_kind IN ('source','label','url')
                       AND EXISTS (SELECT 1 FROM fbref_control.snapshot_season target
                         WHERE target.snapshot_id=snapshot.snapshot_id
                           AND target.competition_id=alias.competition_id
                           AND target.season_id=alias.season_id)) AS aliases,
                    array(SELECT edition.season_id FROM fbref_control.snapshot_season edition
                          WHERE edition.snapshot_id=snapshot.snapshot_id) AS editions
                FROM fbref_control.registry_snapshot snapshot
                JOIN fbref_control.fetch_attempt attempt
                  ON attempt.attempt_id::text=snapshot.metadata->'history_raw'->>'attempt_id'
                 AND attempt.content_hash=snapshot.content_hash
                 AND attempt.raw_manifest_key=snapshot.metadata->'history_raw'->>'manifest_key'
                 AND attempt.target_id=snapshot.metadata->'history_raw'->>'target_id'
                JOIN fbref_control.observation_processing observed
                  ON observed.logical_refresh_id=attempt.logical_refresh_id
                JOIN fbref_control.competition_registry competition
                  ON competition.source=snapshot.source
                 AND competition.competition_id=snapshot.metadata->>'competition_id'
                WHERE snapshot.source='fbref' AND snapshot.successful
                  AND snapshot.metadata->>'page_kind'='competition'
                  AND observed.parser_version=%s AND observed.typed_parser_version=%s
                  AND observed.stateful_parser_version=%s
                  AND observed.status='succeeded' AND observed.generic_status='succeeded'
                  AND observed.typed_status IN ('succeeded','skipped')
                  AND observed.stateful_status='succeeded' AND observed.validation_status='succeeded'
                  AND EXISTS (SELECT 1 FROM fbref_control.snapshot_season latest
                    WHERE latest.snapshot_id=snapshot.snapshot_id
                      AND latest.season_id=coalesce(competition.metadata->>'advertised_current_season_id',
                                                   competition.metadata->>'last_season'))
                ORDER BY snapshot.metadata->>'competition_id',snapshot.fetched_at DESC
            """,
                (
                    PAGE_DOCUMENT_VERSION,
                    TYPED_BRONZE_PARSER_VERSION,
                    DISCOVERY_PARSER_VERSION,
                ),
            )
            catalogs = {str(row["competition_id"]): row for row in _fetchall(cursor)}
            rows = campaign_rows(competitions, seasons, catalogs)
            for season in seasons:
                if covered_superseded_alias(season, seasons, catalogs):
                    cursor.execute(
                        "DELETE FROM fbref_control.history_campaign_season "
                        "WHERE campaign_id=%s AND competition_id=%s AND season_id=%s",
                        (
                            CAMPAIGN_ID,
                            str(season["competition_id"]),
                            season["season_id"],
                        ),
                    )
            insert_sql = """
                    INSERT INTO fbref_control.history_campaign_season
                      (campaign_id,competition_id,season_id,year,canonical_url,state,catalog_snapshot_id,direct_match_only)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (campaign_id,competition_id,season_id) DO UPDATE
                    SET canonical_url=excluded.canonical_url,
                        catalog_snapshot_id=excluded.catalog_snapshot_id,
                        direct_match_only=excluded.direct_match_only,
                        state=CASE WHEN excluded.state IN ('current_owned','unavailable','missing')
                                   THEN excluded.state
                                   WHEN history_campaign_season.state IN ('current_owned','unavailable','missing')
                                   THEN 'pending' ELSE history_campaign_season.state END,
                        updated_at=clock_timestamp()
                """
            insert_params = [
                (
                    CAMPAIGN_ID,
                    str(row["competition_id"]),
                    row["season_id"],
                    row["year"],
                    row.get("canonical_url"),
                    row["state"],
                    row.get("catalog_snapshot_id"),
                    bool(row.get("direct_match_only")),
                )
                for row in rows
            ]
            if insert_params:
                try:
                    from psycopg2.extras import execute_batch
                except ImportError:
                    execute_batch = None
                if execute_batch is not None and type(cursor).__module__.startswith(
                    "psycopg2"
                ):
                    execute_batch(cursor, insert_sql, insert_params, page_size=500)
                else:
                    for params in insert_params:
                        cursor.execute(insert_sql, params)
            # Missing placeholders stop being debt once that edition is discovered.
            cursor.execute(
                """
                DELETE FROM fbref_control.history_campaign_season AS missing
                WHERE missing.campaign_id=%s AND missing.season_id LIKE 'missing:%%'
                  AND EXISTS (SELECT 1 FROM fbref_control.history_campaign_season actual
                    WHERE actual.campaign_id=missing.campaign_id
                      AND actual.competition_id=missing.competition_id AND actual.year=missing.year
                      AND actual.season_id NOT LIKE 'missing:%%')
            """,
                (CAMPAIGN_ID,),
            )
            scope_cte_fn = getattr(self.control, "_full_frontier_scope_cte", None)
            full_scope_cte = (
                scope_cte_fn(cursor)
                if callable(scope_cte_fn)
                else _FRONTIER_SCOPE_CTE
            )
            cursor.execute(
                full_scope_cte
                + """
                , health AS (
                  SELECT campaign.competition_id,campaign.season_id,
                    count(DISTINCT frontier.target_id) AS discovered,
                    count(DISTINCT frontier.target_id) FILTER (WHERE
                      -- A target parked on 301/308 is done with a reason until
                      -- the redirect registry (#1933); its siblings still count.
                      NOT (frontier.state = 'quarantined'
                           AND frontier.last_error_class = 'RedirectUnresolved')
                      AND (frontier.state <> 'fetched' OR frontier.last_content_hash IS NULL
                      OR NOT EXISTS (
                        SELECT 1 FROM fbref_control.fetch_attempt attempt
                        JOIN fbref_control.observation_processing observed
                          ON observed.logical_refresh_id=attempt.logical_refresh_id
                        WHERE attempt.target_id=frontier.target_id
                          AND attempt.content_hash=frontier.last_content_hash
                          AND attempt.status='succeeded'
                          AND observed.parser_version=%s AND observed.typed_parser_version=%s
                          AND observed.stateful_parser_version=%s
                          AND observed.status='succeeded' AND observed.generic_status='succeeded'
                          AND observed.typed_status IN ('succeeded','skipped')
                          AND observed.stateful_status IN ('succeeded','skipped')
                          AND observed.validation_status='succeeded'
                      ))) AS remaining,
                    bool_or(frontier.page_kind='season' OR (campaign.direct_match_only AND frontier.page_kind='match')) AS root_seen
                  FROM fbref_control.history_campaign_season campaign
                  LEFT JOIN canonical_scope scope ON scope.competition_id=campaign.competition_id
                    AND scope.season_id=campaign.season_id AND scope.source='fbref'
                  LEFT JOIN fbref_control.page_frontier frontier ON frontier.target_id=scope.target_id
                    AND frontier.page_kind=ANY(%s)
                    AND strpos(frontier.canonical_url,'#superseded:')=0
                  WHERE campaign.campaign_id=%s AND campaign.state NOT IN ('current_owned','unavailable','missing')
                  GROUP BY campaign.competition_id,campaign.season_id
                )
                UPDATE fbref_control.history_campaign_season campaign
                SET state=CASE WHEN health.discovered>0 AND health.root_seen AND health.remaining=0
                               THEN 'closed' WHEN health.discovered>0 THEN 'in_progress' ELSE 'pending' END,
                    discovered=health.discovered,remaining=health.remaining,
                    updated_at=clock_timestamp()
                FROM health WHERE campaign.campaign_id=%s
                  AND campaign.competition_id=health.competition_id AND campaign.season_id=health.season_id
            """,
                (
                    PAGE_DOCUMENT_VERSION,
                    TYPED_BRONZE_PARSER_VERSION,
                    DISCOVERY_PARSER_VERSION,
                    list(HISTORY_PAGE_KINDS),
                    CAMPAIGN_ID,
                    CAMPAIGN_ID,
                ),
            )
        return self.summary()

    def summary(self):
        with self.control._transaction() as cursor:
            cursor.execute(
                "SELECT year,state,count(*) AS count FROM fbref_control.history_campaign_season "
                "WHERE campaign_id=%s GROUP BY year,state ORDER BY year DESC,state",
                (CAMPAIGN_ID,),
            )
            years = {}
            for row in _fetchall(cursor):
                years.setdefault(str(row["year"]), {})[row["state"]] = int(row["count"])
            return {"campaign_id": CAMPAIGN_ID, "years": years}

    def select(self, run_id):
        """Pin one season for this logical run; retries retain membership."""
        with self.control._transaction() as cursor:
            cursor.execute(
                "SELECT metadata FROM fbref_control.crawl_run WHERE run_id=%s FOR UPDATE",
                (run_id,),
            )
            run = _fetchone(cursor)
            pinned = run["metadata"].get("history_seasons")
            if pinned:
                return pinned
            cursor.execute(
                """
                WITH ranked AS (
                    SELECT competition_id, season_id, canonical_url, direct_match_only, year, state,
                           CASE WHEN year >= %s THEN 0 ELSE 1 END AS window_rank,
                           CASE
                             WHEN competition_id = ANY(%s) THEN 0
                             WHEN competition_id = ANY(%s) THEN 1
                             ELSE 2
                           END AS tier_rank
                    FROM fbref_control.history_campaign_season
                    WHERE campaign_id = %s
                ),
                active_bucket AS (
                    SELECT window_rank, tier_rank
                    FROM ranked
                    WHERE state IN ('pending', 'in_progress')
                      AND canonical_url IS NOT NULL
                    ORDER BY window_rank, tier_rank
                    LIMIT 1
                ),
                barrier AS (
                    SELECT max(r.year) AS barrier_year
                    FROM ranked r
                    JOIN active_bucket b
                      ON r.window_rank = b.window_rank AND r.tier_rank = b.tier_rank
                    WHERE r.state IN ('pending', 'in_progress', 'missing')
                )
                SELECT r.competition_id, r.season_id, r.canonical_url, r.direct_match_only
                FROM ranked r
                JOIN active_bucket b
                  ON r.window_rank = b.window_rank AND r.tier_rank = b.tier_rank
                JOIN barrier
                  ON r.year = barrier.barrier_year
                WHERE r.state IN ('pending', 'in_progress')
                  AND r.canonical_url IS NOT NULL
                ORDER BY r.year DESC, r.competition_id, r.season_id
                LIMIT 1
            """,
                (
                    LAST_PRIORITY_YEAR,
                    list(HISTORY_PRIORITY_TIER_1_COMPETITIONS),
                    list(HISTORY_PRIORITY_TIER_2_COMPETITIONS),
                    CAMPAIGN_ID,
                ),
            )
            selected = _fetchall(cursor)
            from psycopg2.extras import Json

            cursor.execute(
                "UPDATE fbref_control.crawl_run SET metadata=metadata || %s::jsonb WHERE run_id=%s",
                (
                    Json(
                        {"history_campaign": CAMPAIGN_ID, "history_seasons": selected}
                    ),
                    run_id,
                ),
            )
            return selected

    def page_seconds(self):
        with self.control._transaction() as cursor:
            cursor.execute("""SELECT max(ceil((fetch_ms+parse_ms)::numeric/pages)) AS seconds
                FROM (SELECT * FROM fbref_control.history_timing ORDER BY observed_at DESC LIMIT 100) recent
                WHERE pages>0""")
            row = _fetchone(cursor)
            if row["seconds"] is not None:
                return max(
                    HISTORY_PAGE_SECONDS_FLOOR, math.ceil(float(row["seconds"]) / 1000)
                )
            # Batch claim/completion timestamps include other pages' work.
            # Only measured work and one unambiguous successful fetch qualify.
            cursor.execute(
                """WITH measured AS (
                SELECT observed.completed_at, observed.processing_work_ms,
                  (SELECT max(attempt.latency_ms)
                   FROM fbref_control.fetch_attempt attempt
                   WHERE attempt.logical_refresh_id=observed.logical_refresh_id
                     AND attempt.target_id=observed.target_id
                     AND attempt.content_hash=observed.content_hash
                     AND attempt.status='succeeded'
                   HAVING count(*)=1) AS fetch_ms
                FROM fbref_control.observation_processing observed
                WHERE observed.status='succeeded' AND observed.generic_status='succeeded'
                  AND observed.typed_status IN ('succeeded','skipped')
                  AND observed.stateful_status IN ('succeeded','skipped')
                  AND observed.validation_status='succeeded'
                  AND observed.parser_version=%s AND observed.typed_parser_version=%s
                  AND observed.stateful_parser_version=%s
                  AND observed.processing_work_ms>0 AND observed.completed_at IS NOT NULL
            ) SELECT max(seconds) AS seconds FROM (
                SELECT (fetch_ms+processing_work_ms)/1000.0 AS seconds
                FROM measured WHERE fetch_ms>0
                ORDER BY completed_at DESC LIMIT 100
            ) timings""",
                (
                    PAGE_DOCUMENT_VERSION,
                    TYPED_BRONZE_PARSER_VERSION,
                    DISCOVERY_PARSER_VERSION,
                ),
            )
            row = _fetchone(cursor)
            if row["seconds"] is None:
                raise RuntimeError(
                    "No successful measured FBref fetch+parse duration; history stays closed"
                )
            return max(HISTORY_PAGE_SECONDS_FLOOR, math.ceil(float(row["seconds"])))

    def batch_seconds(self, shard_size=1):
        """Conservative per-batch duration (seconds) for history slice admission.

        Single-page slices keep the exact per-page max estimator in
        ``page_seconds()``. Multi-page batches join ``crawl_run.metadata`` to
        distinguish batched runs from legacy ``shard_size=1`` runs, normalize
        each run by fractional batch count ``max(1.0, pages / run_shard)``,
        take the 85th percentile with a ``HISTORY_BATCH_SECONDS_FLOOR`` floor,
        and cap cold-start samples (``len < 3``) at
        ``HISTORY_BATCH_COLD_START_CAP_SECONDS`` so one outlier backs off to a
        single batch instead of deadlocking future slices.
        """
        if isinstance(shard_size, bool):
            raise ValueError("shard_size must be a positive integer")
        try:
            shard = int(shard_size)
        except (TypeError, ValueError) as exc:
            raise ValueError("shard_size must be a positive integer") from exc
        if shard < 1:
            raise ValueError("shard_size must be a positive integer")
        if shard == 1:
            return self.page_seconds()
        with self.control._transaction() as cursor:
            cursor.execute(
                """SELECT ht.pages, ht.fetch_ms, ht.parse_ms, cr.metadata AS run_metadata
                FROM fbref_control.history_timing ht
                LEFT JOIN fbref_control.crawl_run cr ON cr.run_id = ht.run_id
                WHERE ht.pages > 0
                ORDER BY ht.observed_at DESC
                LIMIT 12"""
            )
            rows = _fetchall(cursor)
        if not rows:
            # Fail-closed when no measured timing exists anywhere; otherwise
            # apply at least the multi-page batch floor.
            return max(HISTORY_BATCH_SECONDS_FLOOR, self.page_seconds())
        batched_full = []
        batched_all = []
        legacy_all = []
        min_full_pages = max(2, shard // 2)
        for row in rows:
            pages = int(row["pages"] or 0)
            if pages <= 0:
                continue
            total_ms = int(row["fetch_ms"] or 0) + int(row["parse_ms"] or 0)
            if total_ms <= 0:
                continue
            raw_meta = row.get("run_metadata")
            if isinstance(raw_meta, str):
                try:
                    raw_meta = json.loads(raw_meta)
                except ValueError:
                    raw_meta = {}
            run_shard = None
            if isinstance(raw_meta, dict) and raw_meta.get("shard_size") is not None:
                try:
                    parsed_shard = int(raw_meta["shard_size"])
                    if parsed_shard >= 1:
                        run_shard = parsed_shard
                except (TypeError, ValueError):
                    run_shard = None
            if run_shard == 1:
                # Pre-scaleup or canary runs ran 1 page per batch; normalize
                # per single-page batch so multi-page legacy runs do not look
                # like one 35-40m batch during rollout.
                legacy_all.append(math.ceil(total_ms / (1000.0 * max(1, pages))))
            else:
                effective_shard = float(run_shard if run_shard is not None else shard)
                effective_batches = max(1.0, pages / effective_shard)
                per_batch = math.ceil(total_ms / (1000.0 * effective_batches))
                batched_all.append(per_batch)
                if pages >= min_full_pages:
                    batched_full.append(per_batch)
        durations = batched_full or batched_all or legacy_all
        if not durations:
            return max(HISTORY_BATCH_SECONDS_FLOOR, self.page_seconds())
        durations.sort()
        p85 = durations[int(0.85 * (len(durations) - 1))]
        if len(durations) < 3:
            p85 = min(p85, HISTORY_BATCH_COLD_START_CAP_SECONDS)
        return max(HISTORY_BATCH_SECONDS_FLOOR, p85)

    def has_timing(self):
        """True once a history run has recorded measured pages."""
        with self.control._transaction() as cursor:
            cursor.execute(
                """SELECT EXISTS(SELECT 1 FROM fbref_control.history_timing
                WHERE pages>0) AS present"""
            )
            return bool(_fetchone(cursor)["present"])

    def record_timing(self, run_id, result):
        fetch = result.get("fetch") or {}
        parse = result.get("parse") or {}
        fetched = int(fetch.get("fetched") or 0)
        parsed = int(parse.get("parsed") or 0)
        pages = min(fetched, parsed)
        if pages <= 0:
            return
        fetch_ms = int(fetch.get("wall_ms") or 0)
        parse_ms = int(parse.get("wall_ms") or 0)
        if fetch_ms <= 0 or parse_ms <= 0:
            raise ValueError("History timing needs measured fetch and parse durations")
        with self.control._transaction() as cursor:
            cursor.execute(
                """INSERT INTO fbref_control.history_timing(run_id,pages,fetch_ms,parse_ms)
                VALUES (%s,%s,%s,%s) ON CONFLICT(run_id) DO NOTHING""",
                (
                    run_id,
                    pages,
                    fetch_ms,
                    parse_ms,
                ),
            )
