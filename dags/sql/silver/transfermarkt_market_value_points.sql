-- silver.transfermarkt_market_value_points — история рыночной стоимости игроков Transfermarkt (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_market_value_points).
-- Сохраняет строки is_value_removed=true с value_eur IS NULL (инвариант: removed => NULL).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(m.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(m.player_id) AS BIGINT)
            END AS norm_player_id,
            m.*,
            ROW_NUMBER() OVER (
                PARTITION BY
                    CASE WHEN REGEXP_LIKE(TRIM(m.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(m.player_id) AS BIGINT) END,
                    m.mv_date
                ORDER BY
                    m.observed_at DESC NULLS LAST,
                    m._ingested_at DESC NULLS LAST,
                    m._batch_id DESC NULLS LAST,
                    m.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_market_value_points m
        WHERE m.mv_date IS NOT NULL
          AND REGEXP_LIKE(TRIM(m.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(m.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_player_id AS player_id,
    d.mv_date,

    -- Attributes & metadata
    d.player_id AS player_id_raw,
    CASE
        WHEN COALESCE(d.is_value_removed, FALSE) THEN CAST(NULL AS BIGINT)
        ELSE d.value_eur
    END AS value_eur,
    COALESCE(d.is_value_removed, FALSE) AS is_value_removed,
    d.mv_raw,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.club_id) AS BIGINT)
    END AS club_id,
    d.club_id AS club_id_raw,
    d.club_name,
    d.mv_last_change,
    d.age,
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
