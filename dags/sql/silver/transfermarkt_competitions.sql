-- silver.transfermarkt_competitions — актуальный реестр турниров Transfermarkt (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_competitions).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            c.*,
            UPPER(TRIM(c.competition_id)) AS norm_competition_id,
            ROW_NUMBER() OVER (
                PARTITION BY UPPER(TRIM(c.competition_id))
                ORDER BY
                    c.discovered_at DESC NULLS LAST,
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_competitions c
        WHERE c.competition_id IS NOT NULL
          AND TRIM(c.competition_id) <> ''
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_competition_id AS competition_id,

    -- Attributes & metadata
    d.competition_id AS competition_id_raw,
    d.slug,
    d.name,
    d.country,
    d.confederation,
    d.competition_type,
    d.gender,
    d.team_type,
    d.age_category,
    d.season_format,
    d.active,
    d.canonical_competition_id,
    d.classification_status,
    d.classification_evidence,
    d.registry_snapshot_id,
    d.source_url,
    d.discovered_at,
    d.fetched_at,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.source_body_hash AS _bronze_source_body_hash,
    CAST(NULL AS VARCHAR) AS _bronze_raw_capture_id,
    CAST(NULL AS VARCHAR) AS _bronze_source_capture_id
FROM dedup d
