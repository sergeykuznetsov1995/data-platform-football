-- silver.espn_match_events — события матча из Summary (key_event и commentary)
-- (#2704, эпик #2702). Схема-истина: configs/medallion/espn_silver/core_schema.yaml + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year).
-- Зерно: (competition_slug, season_year, event_id, kind, event_key).
-- Ограждение (fencing): INNER JOIN к DISTINCT (competition_slug, season_year, event_id)
-- родительской таблицы iceberg.bronze.espn_match.
-- clock_display ("90'+3'") разбирается в minute и added_minute рядом с clock_seconds;
-- primary_athlete_id / secondary_athlete_id извлекаются из athlete_ids ($[0], $[1]) с
-- сохранением полного массива в athlete_ids_json.
-- Pure SELECT: таблицу, партиции и _silver_created_at добавляет раннер.
WITH fenced_matches AS (
    SELECT DISTINCT
        competition_slug,
        season_year,
        event_id
    FROM iceberg.bronze.espn_match
    WHERE competition_slug IS NOT NULL
      AND season_year IS NOT NULL
      AND event_id IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            e.*,
            ROW_NUMBER() OVER (
                PARTITION BY e.competition_slug, e.season_year, e.event_id, e.kind, e.event_key
                ORDER BY e._ingested_at DESC NULLS LAST,
                    e._source_fetched_at DESC NULLS LAST,
                    e._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_match_events e
        INNER JOIN fenced_matches m
            ON m.competition_slug = e.competition_slug
           AND m.season_year = e.season_year
           AND m.event_id = e.event_id
        WHERE e.competition_slug IS NOT NULL
          AND e.season_year IS NOT NULL
          AND e.event_id IS NOT NULL
          AND e.kind IS NOT NULL
          AND e.event_key IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.competition_slug,
    d.season_year,
    d.event_id,
    d.kind,
    d.event_key,

    -- Post-match
    d.play_id,
    d.sequence,
    d.period,
    d.clock_value AS clock_seconds,
    d.clock_display,
    TRY_CAST(NULLIF(regexp_extract(TRIM(d.clock_display), '^(\d+)', 1), '') AS INTEGER) AS minute,
    TRY_CAST(NULLIF(regexp_extract(TRIM(d.clock_display), '\+(\d+)', 1), '') AS INTEGER)
        AS added_minute,
    d.team_id,
    TRY_CAST(json_extract_scalar(d.athlete_ids, '$[0]') AS BIGINT) AS primary_athlete_id,
    TRY_CAST(json_extract_scalar(d.athlete_ids, '$[1]') AS BIGINT) AS secondary_athlete_id,
    d.type_id,
    d.type_text,
    d.text,
    d.x,
    d.y,
    d.scoring_play,
    d.red_card,
    d.yellow_card,
    d.penalty_kick,
    d.own_goal,
    d.home_score,
    d.away_score,

    -- Raw JSON
    d.athlete_ids AS athlete_ids_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._source_fetched_at AS _bronze_fetched_at,
    d._ingested_at AS _bronze_ingested_at,
    d.parser_version AS _parser_version,
    d.raw_uri AS _raw_uri
FROM dedup d
