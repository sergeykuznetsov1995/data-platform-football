-- silver.transfermarkt_referee_aggregates — длинная EAV-таблица метрик судей за издание (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_referee_aggregates).
-- revisioned, post_period (запрещено для матчей того же издания — data leakage).
-- Сохраняет explicit_none (referees:dash) с metric_value IS NULL; UPPER(TRIM(competition_id)).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT
        norm_referee_id,
        norm_competition_id,
        norm_edition_id,
        norm_metric,
        observed_at,
        referee_id,
        competition_id,
        value,
        raw_value,
        source_row,
        source_column,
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
                WHEN REGEXP_LIKE(TRIM(r.referee_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.referee_id) AS BIGINT)
            END AS norm_referee_id,
            UPPER(TRIM(r.competition_id)) AS norm_competition_id,
            TRIM(r.edition_id) AS norm_edition_id,
            TRIM(r.metric) AS norm_metric,
            r.observed_at,
            r.referee_id,
            r.competition_id,
            r.value,
            r.raw_value,
            r.source_row,
            r.source_column,
            r.observation_status,
            r.status_reason,
            r.source_url,
            r._batch_id,
            r._ingested_at,
            r.source_body_hash,
            r.raw_capture_id,
            r.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY
                    CASE WHEN REGEXP_LIKE(TRIM(r.referee_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.referee_id) AS BIGINT) END,
                    UPPER(TRIM(r.competition_id)),
                    TRIM(r.edition_id),
                    TRIM(r.metric),
                    r.observed_at
                ORDER BY
                    r._ingested_at DESC NULLS LAST,
                    r._batch_id DESC NULLS LAST,
                    r.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_referee_aggregate_observations r
        WHERE r.competition_id IS NOT NULL
          AND TRIM(r.competition_id) <> ''
          AND r.edition_id IS NOT NULL
          AND TRIM(r.edition_id) <> ''
          AND r.metric IS NOT NULL
          AND TRIM(r.metric) <> ''
          AND r.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(r.referee_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(r.referee_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_referee_id AS referee_id,
    d.norm_competition_id AS competition_id,
    d.norm_edition_id AS edition_id,
    d.norm_metric AS metric,
    d.observed_at,

    -- Attributes & metadata
    d.referee_id AS referee_id_raw,
    d.competition_id AS competition_id_raw,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.value), '^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$')
            THEN TRY_CAST(TRIM(d.value) AS DOUBLE)
    END AS metric_value,
    d.value AS metric_value_raw,
    d.raw_value,
    d.source_row,
    d.source_column,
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
