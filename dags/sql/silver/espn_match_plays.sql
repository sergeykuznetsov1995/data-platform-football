-- silver.espn_match_plays — детальные действия play-by-play из ESPN Core (full-турниры)
-- (#2705, эпик #2702). Схема-истина: configs/medallion/espn_silver/core_schema.yaml + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year) — 1-в-1 с Bronze.
-- Зерно: (competition_slug, season_year, event_id, play_id).
-- Ограждение (fencing): дедуплицированный родительский матч в iceberg.bronze.espn_match
-- со статусом deep_state = 'completed' (0 сирот на стыке пачек, 0 fan-out).
-- clock_display ("90'+3'") разбирается в minute и added_minute рядом с clock_seconds;
-- primary/secondary athlete_id и роли извлекаются из id или $ref (.../athletes/<id>...)
-- элементов participants_json с сохранением сырого массива; flags_json распакован в 5 BOOLEAN;
-- маска NULL для xg/xgot при has_xg != true наложена в Bronze (реальные 0.0 сохранены).
-- Все окна и JOIN строго локальны партиции (competition_slug, season_year).
-- Pure SELECT: таблицу, партиции и _silver_created_at добавляет раннер.
WITH fenced_matches AS (
    SELECT
        competition_slug,
        season_year,
        event_id
    FROM (
        SELECT
            m.competition_slug,
            m.season_year,
            m.event_id,
            m.deep_state,
            ROW_NUMBER() OVER (
                PARTITION BY m.competition_slug, m.season_year, m.event_id
                ORDER BY m._ingested_at DESC NULLS LAST,
                    m._source_fetched_at DESC NULLS LAST,
                    m._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_match m
        WHERE m.competition_slug IS NOT NULL
          AND m.season_year IS NOT NULL
          AND m.event_id IS NOT NULL
    ) ranked_matches
    WHERE rn = 1
      AND deep_state = 'completed'
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            p.*,
            ROW_NUMBER() OVER (
                PARTITION BY p.competition_slug, p.season_year, p.event_id, p.play_id
                ORDER BY p._ingested_at DESC NULLS LAST,
                    p._source_fetched_at DESC NULLS LAST,
                    p._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_plays p
        INNER JOIN fenced_matches m
            ON m.competition_slug = p.competition_slug
           AND m.season_year = p.season_year
           AND m.event_id = p.event_id
        WHERE p.competition_slug IS NOT NULL
          AND p.season_year IS NOT NULL
          AND p.event_id IS NOT NULL
          AND p.play_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.competition_slug,
    d.season_year,
    d.event_id,
    d.play_id,

    -- Post-match
    d.period,
    d.clock_value AS clock_seconds,
    d.clock_display,
    TRY_CAST(NULLIF(regexp_extract(TRIM(d.clock_display), '^(\d+)', 1), '') AS INTEGER) AS minute,
    TRY_CAST(NULLIF(regexp_extract(TRIM(d.clock_display), '\+(\d+)', 1), '') AS INTEGER)
        AS added_minute,
    d.team_id,
    d.type_id,
    d.type_text,
    d.text,
    COALESCE(
        TRY_CAST(
            NULLIF(TRIM(json_extract_scalar(d.participants_json, '$[0].athlete.id')), '')
            AS BIGINT
        ),
        TRY_CAST(
            NULLIF(
                regexp_extract(
                    json_extract_scalar(d.participants_json, '$[0].athlete["$ref"]'),
                    '/athletes/(\d+)(?:[/?#]|$)',
                    1
                ),
                ''
            ) AS BIGINT
        )
    ) AS primary_athlete_id,
    json_extract_scalar(d.participants_json, '$[0].type') AS primary_participant_type,
    COALESCE(
        TRY_CAST(
            NULLIF(TRIM(json_extract_scalar(d.participants_json, '$[1].athlete.id')), '')
            AS BIGINT
        ),
        TRY_CAST(
            NULLIF(
                regexp_extract(
                    json_extract_scalar(d.participants_json, '$[1].athlete["$ref"]'),
                    '/athletes/(\d+)(?:[/?#]|$)',
                    1
                ),
                ''
            ) AS BIGINT
        )
    ) AS secondary_athlete_id,
    json_extract_scalar(d.participants_json, '$[1].type') AS secondary_participant_type,
    TRY_CAST(json_extract_scalar(d.flags_json, '$.scoringPlay') AS BOOLEAN) AS scoring_play,
    TRY_CAST(json_extract_scalar(d.flags_json, '$.redCard') AS BOOLEAN) AS red_card,
    TRY_CAST(json_extract_scalar(d.flags_json, '$.yellowCard') AS BOOLEAN) AS yellow_card,
    TRY_CAST(json_extract_scalar(d.flags_json, '$.penaltyKick') AS BOOLEAN) AS penalty_kick,
    TRY_CAST(json_extract_scalar(d.flags_json, '$.ownGoal') AS BOOLEAN) AS own_goal,
    d.x,
    d.y,
    d.x2,
    d.y2,
    d.goal_y,
    d.goal_z,
    d.xg,
    d.xgot,

    -- Raw JSON
    d.participants_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._source_fetched_at AS _bronze_fetched_at,
    d._ingested_at AS _bronze_ingested_at,
    d.parser_version AS _parser_version,
    d.raw_uri AS _raw_uri
FROM dedup d
