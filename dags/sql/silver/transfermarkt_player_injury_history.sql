-- silver.transfermarkt_player_injury_history — исторические эпизоды травм игроков (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_player_injury_history).
-- revisioned: актуальная ревизия (player_id, episode_key) с сохранением first_observed_at = MIN(observed_at).
-- Не смешивать с squad_memberships.injury_text и будущей Волной 2 current_injury.
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
ranked AS (
    SELECT
        norm_player_id,
        norm_episode_key,
        player_id,
        injury,
        injury_id,
        category,
        season_id,
        season_label,
        from_date,
        until_date,
        days,
        duration_days,
        games_missed,
        MIN(observed_at) OVER (PARTITION BY norm_player_id, norm_episode_key) AS first_observed_at,
        observed_at,
        observation_status,
        status_reason,
        source_url,
        page_number,
        affected_clubs_json,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id,
        ROW_NUMBER() OVER (
            PARTITION BY norm_player_id, norm_episode_key
            ORDER BY
                observed_at DESC NULLS LAST,
                _ingested_at DESC NULLS LAST,
                _batch_id DESC NULLS LAST,
                source_body_hash DESC NULLS LAST
        ) AS rn
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(i.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(i.player_id) AS BIGINT)
            END AS norm_player_id,
            TRIM(i.episode_key) AS norm_episode_key,
            i.player_id,
            i.injury,
            i.injury_id,
            i.category,
            i.season_id,
            i.season_label,
            i.from_date,
            i.until_date,
            i.days,
            i.duration_days,
            i.games_missed,
            i.observed_at,
            i.observation_status,
            i.status_reason,
            i.source_url,
            i.page_number,
            i.affected_clubs_json,
            i._batch_id,
            i._ingested_at,
            i.source_body_hash,
            i.raw_capture_id,
            i.source_capture_id
        FROM iceberg.bronze.transfermarkt_player_injury_history_observations i
        WHERE i.episode_key IS NOT NULL
          AND TRIM(i.episode_key) <> ''
          AND i.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(i.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(i.player_id) AS BIGINT) IS NOT NULL
    ) base
)
SELECT
    -- Identity
    r.norm_player_id AS player_id,
    r.norm_episode_key AS episode_key,

    -- Attributes & metadata
    r.player_id AS player_id_raw,
    r.injury,
    r.injury_id,
    r.category,
    r.season_id,
    r.season_label,
    r.from_date,
    r.until_date,
    r.days,
    r.duration_days,
    r.games_missed,
    r.first_observed_at,
    r.observed_at,
    r.observation_status,
    r.status_reason,
    r.source_url,
    r.page_number,

    -- Raw JSON
    r.affected_clubs_json,

    -- Lineage
    r._batch_id AS _bronze_batch_id,
    r._ingested_at AS _bronze_ingested_at,
    r.source_body_hash AS _bronze_source_body_hash,
    r.raw_capture_id AS _bronze_raw_capture_id,
    r.source_capture_id AS _bronze_source_capture_id
FROM ranked r
WHERE r.rn = 1
