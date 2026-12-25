-- silver.transfermarkt_coach_stints — стинты главных тренеров Transfermarkt (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_coach_stints).
-- last_write: 1 роль Manager; без xref-join; отдельно от штаба клубов (transfermarkt_club_staff).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT
        norm_stint_id,
        norm_coach_id,
        coach_id,
        club_id,
        coach_slug,
        name,
        role,
        appointed_date,
        left_date,
        observed_at,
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
            TRIM(c.stint_id) AS norm_stint_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(c.coach_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.coach_id) AS BIGINT)
            END AS norm_coach_id,
            c.coach_id,
            c.club_id,
            c.coach_slug,
            c.name,
            c.role,
            c.appointed_date,
            c.left_date,
            c.observed_at,
            c.observation_status,
            c.status_reason,
            c.source_url,
            c._batch_id,
            c._ingested_at,
            c.source_body_hash,
            c.raw_capture_id,
            c.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY TRIM(c.stint_id)
                ORDER BY
                    c.observed_at DESC NULLS LAST,
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_coach_stints c
        WHERE c.stint_id IS NOT NULL
          AND TRIM(c.stint_id) <> ''
          AND REGEXP_LIKE(TRIM(c.coach_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.coach_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_stint_id AS stint_id,

    -- Attributes & metadata
    d.norm_coach_id AS coach_id,
    d.coach_id AS coach_id_raw,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.club_id) AS BIGINT)
    END AS club_id,
    d.club_id AS club_id_raw,
    d.coach_slug,
    d.name AS coach_name,
    d.role,
    d.appointed_date,
    d.left_date,
    d.observed_at,
    d.observation_status,
    d.status_reason,
    d.source_url,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.source_body_hash AS _bronze_source_body_hash,
    d.raw_capture_id AS _bronze_raw_capture_id,
    d.source_capture_id AS _bronze_source_capture_id
FROM dedup d
