-- silver.whoscored_stage_performance — снимок таблицы результативности стадии WhoScored (wss2, #2863, эпик #2853).
-- Схема-истина: configs/medallion/whoscored_silver/core_schema.yaml (tables.whoscored_stage_performance).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
-- ВАЖНО: снимок на дату сбора (snapshot_captured_at); запрет для прематч-ML без as-of витрины в Gold.
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.league, s.season, s.stage_id, s.table_index, s.block_index, s.row_index
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._scope_batch_id DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.whoscored_stage_performance_current s
        WHERE s._scope_batch_id IS NOT NULL
          AND s.league IS NOT NULL
          AND s.league <> ''
          AND s.season IS NOT NULL
          AND s.season <> ''
          AND s.stage_id IS NOT NULL
          AND s.table_index IS NOT NULL
          AND s.block_index IS NOT NULL
          AND s.row_index IS NOT NULL
          AND s._ingested_at IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Natural key
    d.league,
    d.season,
    d.stage_id,
    d.table_index,
    d.block_index,
    d.row_index,

    -- Attributes
    d.entity_key,
    d.source_season_id,
    d.table_type,
    d.source_path,
    d.start_date,
    d.end_date,
    d.team_id,
    d.team AS team_name,
    d."rank" AS stage_rank,
    d.played,
    d.points,
    d.group_name,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS snapshot_captured_at,

    -- Raw JSON
    d.source_values_json,
    d.source_raw_json,
    d.table_raw_json,

    -- Lineage
    COALESCE(d._scope_batch_id, d._batch_id) AS _bronze_batch_id,
    CAST(d._ingested_at AS TIMESTAMP(6)) AS _bronze_ingested_at,
    d._payload_sha256 AS _bronze_payload_sha256,
    d._parser_version AS _bronze_parser_version
FROM dedup d
