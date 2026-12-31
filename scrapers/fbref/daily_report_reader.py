"""Bounded SELECT-only snapshot collection for the daily host report."""

from datetime import date, datetime, timedelta
import json
import re
from typing import Callable

from scrapers.fbref.daily_report import adult_competition, instant, page_age_scope
from scrapers.fbref.policy import PUBLICATION_FRESHNESS_PAGE_KINDS
from scrapers.fbref.weekly_report import completed_week

REGISTRY_SQL = """
SELECT jsonb_build_object(
 'competitions', (SELECT coalesce(jsonb_agg(c), '[]') FROM (
   SELECT competition_id,name,gender,classification,crawl_state,present,lifecycle_state,
          jsonb_build_object('source_section',metadata->'source_section',
                             'current_scope_lifecycle',metadata->'current_scope_lifecycle',
                             'current_scope_reason',metadata->'current_scope_reason') AS metadata
   FROM fbref_control.competition_registry WHERE source='fbref') c),
 'seasons', (SELECT coalesce(jsonb_agg(s), '[]') FROM (
   SELECT competition_id,season_id,is_current,present,lifecycle_state
   FROM fbref_control.season_registry WHERE source='fbref') s),
 'schedule_health', (SELECT coalesce(jsonb_agg(h), '[]') FROM (
   SELECT s.competition_id, s.season_id,
          bool_or(f.page_kind = 'schedule' AND f.last_fetched_at IS NOT NULL
                  AND f.last_fetched_at <= '{cutoff}'::timestamptz
                  AND f.last_fetched_at >= '{cutoff}'::timestamptz - interval '24 hours'
                  AND EXISTS (SELECT 1 FROM fbref_control.dataset_manifest m
                      WHERE m.target_id=f.target_id AND m.content_hash=f.last_content_hash
                        AND m.dataset='typed:schedule' AND m.parse_status='succeeded'
                        AND m.persistence_status='succeeded' AND m.validation_status='succeeded'
                        AND m.completed_at <= '{cutoff}'::timestamptz)) AS fetched
   FROM fbref_control.season_registry s
   LEFT JOIN fbref_control.page_frontier f
     ON f.source_ids->>'competition_id' = s.competition_id
    AND f.source_ids->>'season_id' = s.season_id
   WHERE s.present
   GROUP BY s.competition_id,s.season_id
 ) h)
)::text
"""

OBSERVATIONS_SQL = """
SELECT coalesce(jsonb_agg(o), '[]')::text
FROM fbref_control.match_report_observation o
JOIN fbref_control.season_registry s USING (competition_id,season_id)
WHERE o.first_seen_at <= '{cutoff}'::timestamptz
"""

READINESS_SQL = """
SELECT coalesce(jsonb_agg(r), '[]')::text FROM (
 SELECT o.competition_id,o.season_id,o.match_id,
        min(a.finished_at) AS first_fetch_at,
        min(CASE WHEN p.completed_at IS NOT NULL AND t.completed_at IS NOT NULL
                 THEN greatest(p.completed_at, t.completed_at) END) AS bronze_ready_at
 FROM fbref_control.match_report_observation o
 JOIN fbref_control.season_registry s USING (competition_id,season_id)
 JOIN fbref_control.page_frontier f ON f.target_id = 'fbref:match:' || o.match_id
 LEFT JOIN fbref_control.fetch_attempt a ON a.target_id = f.target_id
  AND a.status = 'succeeded' AND a.http_status IN (200,304)
  AND a.finished_at <= '{cutoff}'::timestamptz
 LEFT JOIN fbref_control.dataset_manifest p ON p.target_id = f.target_id
  AND p.content_hash = a.content_hash AND p.dataset = '__page__'
  AND p.parse_status = 'succeeded' AND p.persistence_status = 'succeeded'
  AND p.validation_status = 'succeeded'
  AND p.completed_at >= o.first_completed_seen_at
  AND p.completed_at <= '{cutoff}'::timestamptz
 LEFT JOIN fbref_control.dataset_manifest t ON t.target_id = f.target_id
  AND t.content_hash = p.content_hash AND t.dataset = 'typed:__complete__'
  -- The typed writer marks scored content even when the competition has no lineup or event data.
  AND t.error_message = 'scored_match_requires_rows'
  AND t.parse_status = 'succeeded' AND t.persistence_status = 'succeeded'
  AND t.validation_status = 'succeeded'
  AND t.completed_at >= o.first_completed_seen_at
  AND t.completed_at <= '{cutoff}'::timestamptz
 WHERE o.first_seen_at <= '{cutoff}'::timestamptz
 GROUP BY o.competition_id,o.season_id,o.match_id
) r
"""


# Stored scopes preserve canonical aliases and provenance without scanning edges.
# Fail closed during initial backfill or after an out-of-band registry edit.
PAGE_AGES_SQL = """
WITH classified AS MATERIALIZED (
 SELECT f.target_id,f.page_kind,f.last_content_hash,
        scope.is_complete AND NOT scope.pending AS scope_summary_ready,
        extract(epoch FROM ('{cutoff}'::timestamptz - f.last_fetched_at))::double precision / 3600 AS age_hours,
        CASE WHEN f.page_kind='squad' AND
          (string_to_array(regexp_replace(split_part(split_part(f.canonical_url, '?', 1), '#', 1),
            '^([A-Za-z][A-Za-z0-9+.-]*:)?//[^/]*|;[^/]*$', '', 'g'), '/'))[5:]
            && ARRAY['matchlogs','goallogs','history','wages'] THEN 'non_roster'
        WHEN f.page_kind <> 'competition_index' AND NOT (
          coalesce(scope.has_current_ownership,false)
          AND NOT coalesce(scope.competition_missing,true)
          AND NOT coalesce(scope.has_female,false)
          AND NOT coalesce(scope.has_unknown,true)
          AND NOT coalesce(scope.inactive_competition,true)
          AND NOT coalesce(scope.invalid_season,true)
          AND EXISTS (
            SELECT 1 FROM jsonb_array_elements(scope.scopes) e
            WHERE e->>'competition_id' IN (SELECT jsonb_array_elements_text({active_competitions}::jsonb))
              AND (f.page_kind='competition' OR EXISTS (
                SELECT 1 FROM jsonb_to_recordset({current_pairs}::jsonb) AS p(competition_id text,season_id text)
                WHERE p.competition_id=e->>'competition_id' AND p.season_id=e->>'season_id'))
          )) THEN 'outside_current_adult_scope' END AS reason
 FROM fbref_control.page_frontier f
 LEFT JOIN fbref_control.page_scope_summary scope USING (target_id)
 WHERE f.source='fbref' AND f.refresh_policy <> 'historical_once'
   AND f.state NOT IN ('dead','skipped','quarantined') AND f.created_at <= '{cutoff}'::timestamptz
), kinds AS (
 SELECT page_kind, CASE WHEN page_kind='squad' THEN 672
   WHEN page_kind IN ('match','schedule','competition_index') THEN 24
   WHEN page_kind IN ('player','matchlog') THEN 720 ELSE 168 END AS sla_hours
 FROM (SELECT DISTINCT page_kind FROM classified
       UNION SELECT jsonb_array_elements_text({page_kinds}::jsonb)) k
), counts AS (
 SELECT page_kind,count(*) AS total,
        count(*) FILTER (WHERE age_hours >= 0 AND age_hours < sla_hours) AS fresh,
        count(*) FILTER (WHERE age_hours IS NULL) AS never,
        count(*) FILTER (WHERE age_hours >= sla_hours) AS aged,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY age_hours) FILTER (WHERE age_hours >= 0) AS median_hours,
        percentile_cont(0.95) WITHIN GROUP (ORDER BY age_hours) FILTER (WHERE age_hours >= 0) AS p95_hours,
        max(age_hours) FILTER (WHERE age_hours >= 0) AS max_hours
 FROM classified JOIN kinds USING (page_kind) WHERE reason IS NULL GROUP BY page_kind
), metrics AS (
 SELECT k.page_kind,jsonb_build_object(
   'total',coalesce(c.total,0),'sla_hours',k.sla_hours,'fresh',coalesce(c.fresh,0),
   'fresh_percent',100.0*c.fresh/nullif(c.total,0),'never',coalesce(c.never,0),'aged',coalesce(c.aged,0),
   'median_hours',c.median_hours,'p95_hours',c.p95_hours,'max_hours',c.max_hours) AS metrics
 FROM kinds k LEFT JOIN counts c USING (page_kind)
)
SELECT CASE WHEN coalesce((SELECT bool_or(NOT coalesce(scope_summary_ready,false)) FROM classified),false)
  OR EXISTS (SELECT 1 FROM fbref_control.page_scope_registry_dirty)
 THEN jsonb_build_object('error','scope_summary_incomplete')::text
 ELSE jsonb_build_object(
   'cutoff','{cutoff}',
   'by_kind',(SELECT jsonb_object_agg(page_kind,metrics) FROM metrics),
   'excluded',(SELECT coalesce(jsonb_object_agg(reason,n),'{}'::jsonb) FROM (
     SELECT reason,count(*) AS n FROM classified WHERE reason IS NOT NULL GROUP BY reason) reasons),
   'standings_confirmed_seasons',(SELECT count(*) FROM classified f WHERE
     CASE WHEN f.page_kind='season' AND f.reason IS NULL THEN
       CASE WHEN EXISTS (SELECT 1 FROM jsonb_to_recordset({standings_inventory}::jsonb)
           AS i(target_id text,content_hash text)
           WHERE i.target_id=f.target_id
             AND (i.content_hash IS NULL OR i.content_hash=f.last_content_hash)) THEN
         EXISTS (SELECT 1 FROM fbref_control.dataset_manifest m
           WHERE m.target_id=f.target_id AND m.content_hash=f.last_content_hash
             AND m.dataset='__page__' AND m.parse_status='succeeded'
             AND m.persistence_status='succeeded' AND m.validation_status='succeeded'
             AND m.completed_at <= '{cutoff}'::timestamptz)
         AND (
           EXISTS (SELECT 1 FROM jsonb_to_recordset({standings_inventory}::jsonb)
             AS i(target_id text,content_hash text)
             WHERE i.target_id=f.target_id AND i.content_hash=f.last_content_hash)
           OR EXISTS (SELECT 1 FROM fbref_control.dataset_manifest sm
             WHERE sm.target_id=f.target_id AND sm.content_hash=f.last_content_hash
               AND (sm.dataset='typed:standings' OR sm.dataset ~ '^table:results.*_overall$')
               AND sm.parse_status='succeeded' AND sm.persistence_status='succeeded'
               AND sm.validation_status='succeeded'
               AND sm.completed_at <= '{cutoff}'::timestamptz)
         )
       ELSE false END ELSE false END)
 )::text END
"""


def page_ages_query(snapshot: dict, as_of: datetime) -> str:
    """Pass the existing Python scope rules as escaped JSON SQL literals."""
    active, pairs = page_age_scope(snapshot)
    inventory = sorted(
        {(r["target_id"], r.get("content_hash")) for r in snapshot.get("standings_inventory", [])},
        key=lambda pair: tuple("" if part is None else str(part) for part in pair),
    )
    values = {
        "active_competitions": sorted(active),
        "current_pairs": [{"competition_id": cid, "season_id": sid} for cid, sid in sorted(pairs)],
        "page_kinds": sorted(PUBLICATION_FRESHNESS_PAGE_KINDS),
        "standings_inventory": [
            ({"target_id": target, "content_hash": digest} if digest is not None else {"target_id": target})
            for target, digest in inventory
        ],
    }
    # Replace placeholders in one pass: source values cannot introduce another placeholder.
    literals = {key: "E'" + json.dumps(value).replace("\\", "\\\\").replace("'", "''") + "'"
                for key, value in values.items()}
    literals["cutoff"] = instant(as_of).isoformat()
    return re.sub(r"\{([a-z_]+)\}", lambda match: literals[match[1]], PAGE_AGES_SQL)


PAGE_AGE_EXCLUSIONS_SQL = """
SELECT coalesce(jsonb_object_agg(reason,n), '{}')::text FROM (
 SELECT CASE WHEN state IN ('dead','skipped','quarantined') THEN state ELSE 'history' END AS reason,
        count(*) AS n
 FROM fbref_control.page_frontier WHERE source='fbref'
   AND created_at <= '{cutoff}'::timestamptz
   AND (state IN ('dead','skipped','quarantined') OR refresh_policy='historical_once')
 GROUP BY 1
) counts
"""


def _sql_competition_literal(competition_id: object) -> str:
    raw = str(competition_id or "").strip()
    if not raw or any(ord(ch) < 32 for ch in raw):
        raise ValueError(f"Invalid FBref competition_id: {competition_id!r}")
    if raw.isascii() and raw.isdigit():
        raw = str(int(raw))
    return "'" + raw.replace("'", "''") + "'"


def collect_snapshot(pg: Callable, trino: Callable, *, day: date,
                     as_of: datetime, mapping: dict, lookback: int = 14) -> dict:
    """Call injected SELECT executors; never migrate, seed, fetch or publish."""
    resolved_as_of = instant(as_of)
    if resolved_as_of is None:
        raise ValueError("as_of is required and must be timezone-aware")
    cutoff = resolved_as_of.isoformat()
    snapshot = {"competitions": [], "seasons": [], "schedules": [],
                "observations": [], "readiness": [], "schedule_health": [],
                "fotmob_seasons": [], "fotmob_matches": [], "errors": [], "page_age_errors": []}
    def read(label, function, query, default):
        try:
            return function(query)
        except Exception:
            # Driver exceptions may contain credentials: record the failed source only.
            error_key = "page_age_errors" if label in {
                "fbref_page_ages", "fbref_page_age_exclusions", "fbref_standings_inventory"
            } else "errors"
            snapshot[error_key].append({"source": label, "reason": "read_failed"})
            return default
    registry = read("fbref_registry", pg, REGISTRY_SQL.format(cutoff=cutoff), {})
    snapshot.update(registry)
    snapshot["observations"] = read("fbref_observations", pg, OBSERVATIONS_SQL.format(cutoff=cutoff), [])
    snapshot["readiness"] = read("fbref_readiness", pg, READINESS_SQL.format(cutoff=cutoff), [])
    snapshot["standings_inventory"] = read("fbref_standings_inventory", trino, f"""
        SELECT DISTINCT source_target_id AS target_id
        FROM iceberg.bronze.fbref_standings
        WHERE regexp_like(source_table_id, '^results.*_overall$')
          AND _ingested_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
    """, [])
    snapshot["page_ages"] = read("fbref_page_ages", pg, page_ages_query(snapshot, as_of), [])
    if isinstance(snapshot["page_ages"], dict) and snapshot["page_ages"].get("error") == "scope_summary_incomplete":
        snapshot["page_ages"] = []
        snapshot["page_age_errors"].append({"source": "fbref_page_ages", "reason": "scope_summary_incomplete"})
    snapshot["page_age_exclusions"] = read("fbref_page_age_exclusions", pg,
        PAGE_AGE_EXCLUSIONS_SQL.replace("{cutoff}", cutoff), {})
    adults = {
        str(c["competition_id"]).strip()
        for c in snapshot["competitions"]
        if adult_competition(c) and str(c.get("competition_id") or "").strip()
    }
    if not adults:
        snapshot["errors"].append({"source": "fbref_registry", "reason": "empty_adult_universe"})
        return snapshot
    fb_ids = ",".join(_sql_competition_literal(cid) for cid in sorted(adults))
    week_start, week_end = completed_week(as_of)
    start = min(day - timedelta(days=lookback - 1), week_start).isoformat()
    end = max(day, week_end - timedelta(days=1)).isoformat()
    snapshot["coverage"] = {"start": start, "end": end, "as_of": cutoff}
    snapshot["schedules"] = read("fbref_schedule", trino, f"""
        SELECT source_competition_id,source_season_id,date,time,home,away,score,notes,match_url
        FROM iceberg.bronze.fbref_schedule
        WHERE source_competition_id IN ({fb_ids})
          AND try_cast(date AS date) BETWEEN DATE '{start}' - INTERVAL '1' DAY AND DATE '{end}' + INTERVAL '1' DAY
          AND _ingested_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
    """, [])
    fm_ids = sorted({str(int(fid)) for cid in adults for fid in mapping.get(cid, {}).get("fotmob_ids", [])})
    if not fm_ids:
        return snapshot
    fm_list = ",".join("'" + fid + "'" for fid in fm_ids)
    # FotMob stores UTC timestamps without a zone. Mark their ISO strings as UTC.
    snapshot["fotmob_seasons"] = read("fotmob_season_manifest", trino, f"""
        WITH evidence AS (
          SELECT *, coalesce(
            try(CAST(from_iso8601_timestamp(json_extract_scalar(
              capabilities_json, '$.source_observed_at')) AT TIME ZONE 'UTC' AS timestamp)),
            fetched_at) AS validated_at
          FROM iceberg.bronze.fotmob_ingest_manifest
        )
        SELECT competition_id,source_season_key AS season_key,
               to_iso8601(max(fetched_at)) || 'Z' AS fetched_at,
               to_iso8601(max(validated_at)) || 'Z' AS validated_at
        FROM evidence
        WHERE target_type = 'league_season' AND competition_id IN ({fm_list})
          AND status IN ('success','not_modified') AND NOT coalesce(stale,false)
          AND fetched_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
          AND validated_at >= fetched_at
          AND validated_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
          AND completed_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
        GROUP BY competition_id,source_season_key
    """, [])
    snapshot["fotmob_phase_catalog"] = read("fotmob_phase_catalog", trino, f"""
        WITH evidence AS (
          SELECT competition_id,batch_id,fetched_at,completed_at,stale,coalesce(
            try(CAST(from_iso8601_timestamp(json_extract_scalar(
              capabilities_json, '$.source_observed_at')) AT TIME ZONE 'UTC' AS timestamp)),
            fetched_at) AS validated_at
          FROM iceberg.bronze.fotmob_ingest_manifest
          WHERE target_type='competition_seasons' AND competition_id IN ({fm_list})
            AND status IN ('success','not_modified')
        ), catalogs AS (
          SELECT competition_id,batch_id,fetched_at,validated_at,stale,
                 row_number() OVER (PARTITION BY competition_id
                                    ORDER BY completed_at DESC,batch_id DESC) AS rn
          FROM evidence
          WHERE fetched_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
            AND validated_at >= fetched_at
            AND validated_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
            AND completed_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
        )
        SELECT CAST(s.competition_id AS varchar) AS competition_id,
               s.source_season_key AS season_key,
               to_iso8601(m.fetched_at) || 'Z' AS fetched_at,
               to_iso8601(m.validated_at) || 'Z' AS validated_at
        FROM catalogs m JOIN iceberg.bronze.fotmob_competition_seasons s
          ON s._target_batch_id=m.batch_id
        WHERE m.rn=1 AND NOT coalesce(m.stale,false)
          AND s._ingested_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
    """, [])
    snapshot["fotmob_matches"] = read("fotmob_matches", trino, f"""
        SELECT competition_id,source_season_key AS season_key,match_id,utc_time,timezone,
               finished,cancelled,postponed,awarded
        FROM iceberg.bronze.fotmob_matches_current
        WHERE CAST(competition_id AS varchar) IN ({fm_list})
          AND (try(from_iso8601_timestamp(utc_time)) IS NULL OR
               try(from_iso8601_timestamp(utc_time)) BETWEEN
              from_iso8601_timestamp('{start}T00:00:00Z') - INTERVAL '1' DAY
              AND from_iso8601_timestamp('{end}T23:59:59Z') + INTERVAL '1' DAY)
          AND _observed_at <= CAST(from_iso8601_timestamp('{cutoff}') AT TIME ZONE 'UTC' AS timestamp)
    """, [])
    return snapshot
