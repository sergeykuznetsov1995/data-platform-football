-- silver.whoscored_competitions — каталог соревнований/турниров WhoScored (#2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_competitions).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            c.*,
            ROW_NUMBER() OVER (
                PARTITION BY c.competition_id
                ORDER BY
                    c._ingested_at DESC NULLS LAST,
                    c._catalog_batch_id DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_competitions_current c
        WHERE c._catalog_batch_id IS NOT NULL
          AND c.competition_id IS NOT NULL
          AND c.competition_id <> ''
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.competition_id,

    -- Attributes
    d.region_id,
    d.region_name,
    d.region_code,
    d.region_flag,
    d.tournament_id,
    d.tournament_name,
    d.tournament_url,
    d.sort_order,
    d.source_sex,
    d.eligibility,
    d.classification_reason,
    d.classifier_version,
    d.override_version,

    -- Raw JSON
    d.source_raw_json,

    -- Lineage
    COALESCE(d._catalog_batch_id, d._batch_id) AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    CAST(NULL AS VARCHAR) AS _bronze_payload_sha256,
    CAST(NULL AS VARCHAR) AS _bronze_parser_version
FROM dedup d
