-- silver.whoscored_player_characteristics — характеристики игроков WhoScored (wspr2, #2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_player_characteristics).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
-- ВАЖНО: характеристики отражают снимок профиля на profile_captured_at (as_of_capture).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            c.*,
            ROW_NUMBER() OVER (
                PARTITION BY c.player_id, c.kind, c."name", c."position"
                ORDER BY
                    c._ingested_at DESC NULLS LAST,
                    c._profile_batch_id DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_player_characteristics_current c
        WHERE c._profile_batch_id IS NOT NULL
          AND c.player_id IS NOT NULL
          AND c.kind IS NOT NULL
          AND c.kind <> ''
          AND c."name" IS NOT NULL
          AND c."name" <> ''
          AND c."position" IS NOT NULL
          AND c._ingested_at IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.player_id,
    d.kind,
    d."name",
    d."position",

    -- Attributes
    d.category,
    d."level" AS characteristic_level,
    d.level_class,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS profile_captured_at,

    -- Raw JSON
    d.source_raw_json,

    -- Lineage
    COALESCE(d._profile_batch_id, d._batch_id) AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    d._payload_sha256 AS _bronze_payload_sha256,
    d._parser_version AS _bronze_parser_version
FROM dedup d
