-- silver.transfermarkt_national_career — широкая таблица карьеры игрока в сборной (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_national_career).
-- revisioned: широкий pivot 2 симметричных метрик (appearances, goals — 51 770 -> ~25 885 строк).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
metric_dedup AS (
    SELECT
        norm_player_id,
        norm_national_team_id,
        norm_period,
        observed_at,
        norm_metric,
        player_id,
        national_team_id,
        metric_value,
        shirt_number,
        is_captain,
        national_debut,
        national_last_game,
        national_career_status,
        observation_status,
        status_reason,
        source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(n.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(n.player_id) AS BIGINT)
            END AS norm_player_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(n.national_team_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(n.national_team_id) AS BIGINT)
            END AS norm_national_team_id,
            TRIM(n.period) AS norm_period,
            n.observed_at,
            LOWER(TRIM(n.metric)) AS norm_metric,
            n.player_id,
            n.national_team_id,
            n.metric_value,
            n.shirt_number,
            n.is_captain,
            n.national_debut,
            n.national_last_game,
            n.national_career_status,
            n.observation_status,
            n.status_reason,
            n.source_url,
            n._batch_id,
            n._ingested_at,
            n.source_body_hash,
            n.raw_capture_id,
            n.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY
                    CASE WHEN REGEXP_LIKE(TRIM(n.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(n.player_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(n.national_team_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(n.national_team_id) AS BIGINT) END,
                    TRIM(n.period),
                    n.observed_at,
                    LOWER(TRIM(n.metric))
                ORDER BY
                    n._ingested_at DESC NULLS LAST,
                    n._batch_id DESC NULLS LAST,
                    n.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_national_career_aggregate_observations n
        WHERE n.period IS NOT NULL
          AND TRIM(n.period) <> ''
          AND n.observed_at IS NOT NULL
          AND n.metric IS NOT NULL
          AND LOWER(TRIM(n.metric)) IN ('appearances', 'goals')
          AND REGEXP_LIKE(TRIM(n.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(n.player_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(n.national_team_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(n.national_team_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
pivoted AS (
    SELECT
        norm_player_id AS player_id,
        norm_national_team_id AS national_team_id,
        norm_period AS period,
        observed_at,
        CAST(MAX(CASE WHEN norm_metric = 'appearances' THEN metric_value END) AS BIGINT) AS appearances,
        CAST(MAX(CASE WHEN norm_metric = 'goals' THEN metric_value END) AS BIGINT) AS goals,
        MAX(shirt_number) AS shirt_number_any,
        MAX(national_debut) AS national_debut_any,
        MAX(national_last_game) AS national_last_game_any,
        MAX(national_career_status) AS national_career_status_any,
        MAX(source_url) AS source_url_any
    FROM metric_dedup
    GROUP BY
        norm_player_id,
        norm_national_team_id,
        norm_period,
        observed_at
),
rep AS (
    SELECT
        norm_player_id AS player_id,
        norm_national_team_id AS national_team_id,
        norm_period AS period,
        observed_at,
        player_id AS player_id_raw,
        national_team_id AS national_team_id_raw,
        shirt_number,
        is_captain,
        national_debut,
        national_last_game,
        national_career_status,
        observation_status,
        status_reason,
        source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM (
        SELECT
            m.*,
            ROW_NUMBER() OVER (
                PARTITION BY m.norm_player_id, m.norm_national_team_id, m.norm_period, m.observed_at
                ORDER BY
                    m._ingested_at DESC NULLS LAST,
                    m._batch_id DESC NULLS LAST,
                    m.source_body_hash DESC NULLS LAST,
                    CASE WHEN m.norm_metric = 'appearances' THEN 0 ELSE 1 END ASC
            ) AS rep_rn
        FROM metric_dedup m
    ) ranked
    WHERE rep_rn = 1
)
SELECT
    -- Identity
    p.player_id,
    p.national_team_id,
    p.period,
    p.observed_at,

    -- Attributes & metadata
    r.player_id_raw,
    r.national_team_id_raw,
    p.appearances,
    p.goals,
    COALESCE(r.shirt_number, p.shirt_number_any) AS shirt_number,
    r.is_captain,
    COALESCE(r.national_debut, p.national_debut_any) AS national_debut,
    COALESCE(r.national_last_game, p.national_last_game_any) AS national_last_game,
    COALESCE(r.national_career_status, p.national_career_status_any) AS national_career_status,
    r.observation_status,
    r.status_reason,
    COALESCE(r.source_url, p.source_url_any) AS source_url,

    -- Lineage
    r._batch_id AS _bronze_batch_id,
    r._ingested_at AS _bronze_ingested_at,
    r.source_body_hash AS _bronze_source_body_hash,
    r.raw_capture_id AS _bronze_raw_capture_id,
    r.source_capture_id AS _bronze_source_capture_id
FROM pivoted p
INNER JOIN rep r
    ON p.player_id = r.player_id
   AND p.national_team_id = r.national_team_id
   AND p.period = r.period
   AND p.observed_at = r.observed_at
