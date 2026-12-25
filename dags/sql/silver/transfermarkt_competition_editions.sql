-- silver.transfermarkt_competition_editions — издания (сезоны) турниров Transfermarkt (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_competition_editions).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
staged AS (
    SELECT
        e.*,
        UPPER(TRIM(e.competition_id)) AS norm_competition_id,
        TRIM(e.edition_id) AS norm_edition_id,
        TRIM(e.canonical_season) AS norm_season_slug,
        COALESCE(
            CAST(e.end_date AS DATE),
            CASE
                WHEN LOWER(TRIM(COALESCE(e.season_format, ''))) = 'single_year'
                    THEN TRY_CAST(CONCAT(TRIM(e.edition_id), '-12-31') AS DATE)
                WHEN REGEXP_LIKE(TRIM(e.edition_id), '^[0-9]{4}$')
                    THEN TRY_CAST(CONCAT(CAST(TRY_CAST(TRIM(e.edition_id) AS INTEGER) + 1 AS VARCHAR), '-06-30') AS DATE)
            END
        ) AS derived_edition_end_date
    FROM iceberg.bronze.transfermarkt_competition_editions e
    WHERE e.competition_id IS NOT NULL
      AND TRIM(e.competition_id) <> ''
      AND e.edition_id IS NOT NULL
      AND TRIM(e.edition_id) <> ''
      AND e.canonical_season IS NOT NULL
      AND TRIM(e.canonical_season) <> ''
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.norm_competition_id, s.norm_edition_id
                ORDER BY
                    s.discovered_at DESC NULLS LAST,
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.derived_edition_end_date IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.norm_competition_id AS competition_id,
    d.norm_edition_id AS edition_id,

    -- Attributes & metadata
    d.competition_id AS competition_id_raw,
    d.edition_label,
    d.norm_season_slug AS season_slug,
    d.season_format,
    CAST(d.start_date AS DATE) AS start_date,
    CAST(d.end_date AS DATE) AS end_date,
    d.derived_edition_end_date AS edition_end_date,
    d.active,
    d."current" AS is_current,
    d.participant_count,
    d.participant_hash,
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
