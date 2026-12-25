-- silver.whoscored_event_type_dictionary — словарь кодов типов событий Opta/WhoScored (#2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_event_type_dictionary).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            e.*,
            ROW_NUMBER() OVER (
                PARTITION BY e.event_type_code
                ORDER BY
                    e._dictionary_rank ASC NULLS LAST,
                    e._ingested_at DESC NULLS LAST,
                    e._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_event_type_dictionary_current e
        WHERE e.event_type_code IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.event_type_code,

    -- Attributes
    d.event_type_name,
    d.first_seen_game_id,
    d._dictionary_rank AS dictionary_rank,

    -- Raw JSON
    d.source_raw_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    d.dictionary_sha256 AS _bronze_payload_sha256,
    d.parser_version AS _bronze_parser_version
FROM dedup d
