-- silver.transfermarkt_player_representation — связи игроков с агентами и агентствами (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_player_representation).
-- revisioned: деловой natural_key (player_id, relation_type, representative_key, observed_at) без source_capture_id
-- (source_capture_id вынесен в lineage _bronze_source_capture_id).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT
        norm_player_id,
        norm_relation_type,
        norm_representative_key,
        observed_at,
        player_id,
        representative_id,
        evidence_type,
        evidence_locator,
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
                WHEN REGEXP_LIKE(TRIM(r.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.player_id) AS BIGINT)
            END AS norm_player_id,
            TRIM(r.relation_type) AS norm_relation_type,
            TRIM(r.representative_key) AS norm_representative_key,
            r.observed_at,
            r.player_id,
            r.representative_id,
            r.evidence_type,
            r.evidence_locator,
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
                    CASE WHEN REGEXP_LIKE(TRIM(r.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.player_id) AS BIGINT) END,
                    TRIM(r.relation_type),
                    TRIM(r.representative_key),
                    r.observed_at
                ORDER BY
                    r._ingested_at DESC NULLS LAST,
                    r._batch_id DESC NULLS LAST,
                    r.source_body_hash DESC NULLS LAST,
                    r.source_capture_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_player_representation_observations r
        WHERE r.relation_type IS NOT NULL
          AND TRIM(r.relation_type) <> ''
          AND r.representative_key IS NOT NULL
          AND TRIM(r.representative_key) <> ''
          AND r.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(r.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(r.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_player_id AS player_id,
    d.norm_relation_type AS relation_type,
    d.norm_representative_key AS representative_key,
    d.observed_at,

    -- Attributes & metadata
    d.player_id AS player_id_raw,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.representative_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.representative_id) AS BIGINT)
    END AS representative_id,
    d.representative_id AS representative_id_raw,
    d.evidence_type,
    d.evidence_locator,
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
