-- silver.whoscored_stages — каталог стадий/групп сезонов WhoScored (#2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_stages).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.stage_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._catalog_batch_id DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_stages_current s
        WHERE s._catalog_batch_id IS NOT NULL
          AND s.stage_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.stage_id,

    -- Attributes
    d.competition_id,
    d.league,
    d.season,
    d.region_id,
    d.tournament_id,
    d.league_id,
    d.source_season_id,
    d.season_id,
    d.stage AS stage_name,
    d.source_url,
    d.eligibility,
    d.classification_reason,

    -- Raw JSON
    d.source_raw_json,

    -- Lineage
    COALESCE(d._catalog_batch_id, d._batch_id) AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    CAST(NULL AS VARCHAR) AS _bronze_payload_sha256,
    CAST(NULL AS VARCHAR) AS _bronze_parser_version
FROM dedup d
