-- silver.transfermarkt_achievements — трофеи и достижения получателей Transfermarkt (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_achievements).
-- revisioned: деловой natural_key (recipient_type, recipient_id, achievement_key) без технического source_capture_id
-- (source_capture_id вынесен в lineage _bronze_source_capture_id).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
base AS (
    SELECT
        TRIM(a.recipient_type) AS norm_recipient_type,
        CASE
            WHEN REGEXP_LIKE(TRIM(a.recipient_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.recipient_id) AS BIGINT)
        END AS norm_recipient_id,
        LOWER(TO_HEX(SHA256(TO_UTF8(CONCAT_WS(
            '|',
            COALESCE(a.award_id, ''),
            COALESCE(a.trophy_id, ''),
            COALESCE(a.season_id, ''),
            COALESCE(a.title, ''),
            COALESCE(a.result, ''),
            COALESCE(a.club_id, ''),
            COALESCE(UPPER(TRIM(a.competition_id)), '')
        ))))) AS achievement_key,
        a.recipient_id,
        a.title,
        a.award_id,
        a.trophy_id,
        a.season_id,
        a.season,
        a.result,
        a.club_id,
        a.club_name,
        a.competition_id,
        a.source_row_id,
        a.observed_at,
        a.observation_status,
        a.status_reason,
        a.source_url,
        a._batch_id,
        a._ingested_at,
        a.source_body_hash,
        a.raw_capture_id,
        a.source_capture_id
    FROM iceberg.bronze.transfermarkt_achievement_observations a
    WHERE a.recipient_type IS NOT NULL
      AND TRIM(a.recipient_type) <> ''
      AND a.observed_at IS NOT NULL
      AND REGEXP_LIKE(TRIM(a.recipient_id), '^-?[0-9]+$')
      AND TRY_CAST(TRIM(a.recipient_id) AS BIGINT) IS NOT NULL
),
ranked AS (
    SELECT
        b.norm_recipient_type,
        b.norm_recipient_id,
        b.achievement_key,
        b.recipient_id,
        b.title,
        b.award_id,
        b.trophy_id,
        b.season_id,
        b.season,
        b.result,
        b.club_id,
        b.club_name,
        b.competition_id,
        b.source_row_id,
        MIN(b.observed_at) OVER (
            PARTITION BY b.norm_recipient_type, b.norm_recipient_id, b.achievement_key
        ) AS first_observed_at,
        b.observed_at,
        b.observation_status,
        b.status_reason,
        b.source_url,
        b._batch_id,
        b._ingested_at,
        b.source_body_hash,
        b.raw_capture_id,
        b.source_capture_id,
        ROW_NUMBER() OVER (
            PARTITION BY b.norm_recipient_type, b.norm_recipient_id, b.achievement_key
            ORDER BY
                b.observed_at DESC NULLS LAST,
                b._ingested_at DESC NULLS LAST,
                b._batch_id DESC NULLS LAST,
                b.source_body_hash DESC NULLS LAST,
                b.source_row_id DESC NULLS LAST,
                b.source_capture_id DESC NULLS LAST
        ) AS rn
    FROM base b
)
SELECT
    -- Identity
    r.norm_recipient_type AS recipient_type,
    r.norm_recipient_id AS recipient_id,
    r.achievement_key,

    -- Attributes & metadata
    r.recipient_id AS recipient_id_raw,
    r.title,
    r.award_id,
    r.trophy_id,
    r.season_id,
    r.season AS season_label,
    r.result,
    CASE
        WHEN REGEXP_LIKE(TRIM(r.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.club_id) AS BIGINT)
    END AS club_id,
    r.club_id AS club_id_raw,
    r.club_name,
    NULLIF(UPPER(TRIM(r.competition_id)), '') AS competition_id,
    r.competition_id AS competition_id_raw,
    r.source_row_id,
    r.first_observed_at,
    r.observed_at,
    r.observation_status,
    r.status_reason,
    r.source_url,

    -- Lineage
    r._batch_id AS _bronze_batch_id,
    r._ingested_at AS _bronze_ingested_at,
    r.source_body_hash AS _bronze_source_body_hash,
    r.raw_capture_id AS _bronze_raw_capture_id,
    r.source_capture_id AS _bronze_source_capture_id
FROM ranked r
WHERE r.rn = 1
