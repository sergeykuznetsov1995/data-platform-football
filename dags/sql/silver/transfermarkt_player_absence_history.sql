-- silver.transfermarkt_player_absence_history — исторические эпизоды отсутствий игроков (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_player_absence_history).
-- revisioned: виды отсутствий (other, national_callup, suspension); first_observed_at = MIN(observed_at).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
ranked AS (
    SELECT
        norm_player_id,
        norm_absence_identity,
        player_id,
        club_id,
        competition_id,
        absence_id,
        absence_kind,
        reason_raw,
        season_id,
        season_label,
        since,
        until_date,
        days,
        duration_days,
        games_missed,
        possible_missing_games,
        MIN(observed_at) OVER (PARTITION BY norm_player_id, norm_absence_identity) AS first_observed_at,
        observed_at,
        observation_status,
        status_reason,
        source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id,
        ROW_NUMBER() OVER (
            PARTITION BY norm_player_id, norm_absence_identity
            ORDER BY
                observed_at DESC NULLS LAST,
                _ingested_at DESC NULLS LAST,
                _batch_id DESC NULLS LAST,
                source_body_hash DESC NULLS LAST
        ) AS rn
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT)
            END AS norm_player_id,
            TRIM(a.absence_identity) AS norm_absence_identity,
            a.player_id,
            a.club_id,
            a.competition_id,
            a.absence_id,
            a.absence_kind,
            a.reason_raw,
            a.season_id,
            a.season_label,
            a.since,
            a.until_date,
            a.days,
            a.duration_days,
            a.games_missed,
            a.possible_missing_games,
            a.observed_at,
            a.observation_status,
            a.status_reason,
            a.source_url,
            a._batch_id,
            a._ingested_at,
            a.source_body_hash,
            a.raw_capture_id,
            a.source_capture_id
        FROM iceberg.bronze.transfermarkt_player_absence_history_observations a
        WHERE a.absence_identity IS NOT NULL
          AND TRIM(a.absence_identity) <> ''
          AND a.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(a.player_id) AS BIGINT) IS NOT NULL
    ) base
)
SELECT
    -- Identity
    r.norm_player_id AS player_id,
    r.norm_absence_identity AS absence_identity,

    -- Attributes & metadata
    r.player_id AS player_id_raw,
    CASE
        WHEN REGEXP_LIKE(TRIM(r.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(r.club_id) AS BIGINT)
    END AS club_id,
    r.club_id AS club_id_raw,
    NULLIF(UPPER(TRIM(r.competition_id)), '') AS competition_id,
    r.competition_id AS competition_id_raw,
    r.absence_id,
    r.absence_kind,
    r.reason_raw,
    r.season_id,
    r.season_label,
    r.since,
    r.until_date,
    r.days,
    r.duration_days,
    r.games_missed,
    r.possible_missing_games,
    r.first_observed_at,
    r.observed_at,
    r.observation_status,
    r.status_reason,
    r.source_url,

    -- Lineage
    r._batch_id AS _bronze_batch_id,
    r._ingested_at AS _bronze_ingested_at,
    r.source_body_hash AS _bronze_source_body_hash,
    r.raw_capture_id AS _bronze_raw_capture_id,
    r.source_capture_id AS _bronze_source_capture_id
FROM ranked r
WHERE r.rn = 1
