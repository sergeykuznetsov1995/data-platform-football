-- silver.whoscored_player_profiles — актуальные карточки профилей игроков WhoScored (wspr2, #2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_player_profiles).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
-- ВАЖНО: поля current_team_id, current_team_name, shirt_number и age отражают снимок на profile_captured_at (as_of_capture).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            p.*,
            ROW_NUMBER() OVER (
                PARTITION BY p.player_id
                ORDER BY
                    p.fetched_at DESC NULLS LAST,
                    p._ingested_at DESC NULLS LAST,
                    p._profile_batch_id DESC NULLS LAST,
                    p._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_player_profile_versions p
        WHERE p._profile_batch_id IS NOT NULL
          AND p.player_id IS NOT NULL
          AND COALESCE(p.fetched_at, p._ingested_at) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.player_id,

    -- Attributes
    d."name" AS player_name,
    d.current_team_id,
    d.current_team_name,
    d.shirt_number,
    d.age,
    d.date_of_birth,
    d.height_cm,
    d.nationality,
    d.country_code,
    d.positions,
    d.raw_uri,
    CAST(COALESCE(d.fetched_at, d._ingested_at) AS TIMESTAMP(6)) AS profile_captured_at,

    -- Raw JSON
    d.source_raw_json,

    -- Lineage
    COALESCE(d._profile_batch_id, d._batch_id) AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    d.payload_sha256 AS _bronze_payload_sha256,
    d.parser_version AS _bronze_parser_version
FROM dedup d
