-- silver.transfermarkt_players — актуальный срез игроков Transfermarkt (1 строка на игрока) (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_players).
-- last_write: выбор последнего издания по edition_end_date DESC (НЕ лексикографический MAX(season)).
-- ЗАПРЕЩЕНО для исторического ML (использовать transfermarkt_player_observations по first_observed_at).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
editions_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(e.competition_id)) AS competition_id,
            TRIM(e.edition_id) AS edition_id,
            TRIM(e.canonical_season) AS season_slug,
            COALESCE(
                CAST(e.end_date AS DATE),
                CASE
                    WHEN LOWER(TRIM(COALESCE(e.season_format, ''))) = 'single_year'
                        THEN TRY_CAST(CONCAT(TRIM(e.edition_id), '-12-31') AS DATE)
                    WHEN REGEXP_LIKE(TRIM(e.edition_id), '^[0-9]{4}$')
                        THEN TRY_CAST(CONCAT(CAST(TRY_CAST(TRIM(e.edition_id) AS INTEGER) + 1 AS VARCHAR), '-06-30') AS DATE)
                END
            ) AS edition_end_date,
            ROW_NUMBER() OVER (
                PARTITION BY UPPER(TRIM(e.competition_id)), TRIM(e.edition_id)
                ORDER BY
                    e.discovered_at DESC NULLS LAST,
                    e._ingested_at DESC NULLS LAST,
                    e._batch_id DESC NULLS LAST,
                    e.source_body_hash DESC NULLS LAST
            ) AS ed_rn
        FROM iceberg.bronze.transfermarkt_competition_editions e
        WHERE e.competition_id IS NOT NULL
          AND TRIM(e.competition_id) <> ''
          AND e.edition_id IS NOT NULL
          AND TRIM(e.edition_id) <> ''
          AND e.canonical_season IS NOT NULL
          AND TRIM(e.canonical_season) <> ''
    ) ranked
    WHERE ed_rn = 1
),
editions_by_season AS (
    SELECT
        competition_id,
        edition_id,
        season_slug,
        edition_end_date
    FROM (
        SELECT
            ed.*,
            ROW_NUMBER() OVER (
                PARTITION BY ed.competition_id, ed.season_slug
                ORDER BY
                    ed.edition_end_date DESC NULLS LAST,
                    TRY_CAST(ed.edition_id AS INTEGER) DESC NULLS LAST,
                    ed.edition_id DESC
            ) AS season_rn
        FROM editions_dedup ed
    ) ranked
    WHERE season_rn = 1
),
attr_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(a.league)) AS competition_id,
            TRIM(a.season) AS season_slug,
            COALESCE(TRIM(a.club_id), '') AS club_key,
            CASE
                WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT)
            END AS norm_player_id,
            a.*,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(a.league)),
                    TRIM(a.season),
                    COALESCE(TRIM(a.club_id), ''),
                    CASE WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT) END,
                    a.observed_at
                ORDER BY
                    a._ingested_at DESC NULLS LAST,
                    a._batch_id DESC NULLS LAST,
                    a.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_player_attribute_observations a
        WHERE REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(a.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
contract_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(c.league)) AS competition_id,
            TRIM(c.season) AS season_slug,
            COALESCE(TRIM(c.club_id), '') AS club_key,
            CASE
                WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT)
            END AS norm_player_id,
            c.observed_at,
            c.contract_until,
            c.contract_status,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(c.league)),
                    TRIM(c.season),
                    COALESCE(TRIM(c.club_id), ''),
                    CASE WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT) END,
                    c.observed_at
                ORDER BY
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_player_contract_observations c
        WHERE REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
latest AS (
    SELECT *
    FROM (
        SELECT
            a.norm_player_id AS player_id,
            a.player_id AS player_id_raw,
            a.player_slug,
            a.player_name,
            a.position,
            a.dob,
            a.age,
            a.height_cm,
            a.foot,
            a.nationality,
            a.market_value_eur,
            c.contract_until,
            c.contract_status,
            a.competition_id AS latest_competition_id,
            e.edition_id AS latest_edition_id,
            a.season_slug AS latest_season_slug,
            e.edition_end_date AS latest_edition_end_date,
            CASE
                WHEN REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.club_id) AS BIGINT)
            END AS latest_club_id,
            a.club_id AS latest_club_id_raw,
            a.club_name AS latest_club_name,
            a.observed_at,
            a.observation_status,
            a.status_reason,
            a._batch_id,
            a._ingested_at,
            a.source_body_hash,
            a.raw_capture_id,
            a.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY a.norm_player_id
                ORDER BY
                    e.edition_end_date DESC NULLS LAST,
                    a.observed_at DESC NULLS LAST,
                    a._ingested_at DESC NULLS LAST,
                    a._batch_id DESC NULLS LAST,
                    a.source_body_hash DESC NULLS LAST,
                    a.competition_id ASC NULLS LAST,
                    a.club_id ASC NULLS LAST
            ) AS rn
        FROM attr_dedup a
        LEFT JOIN contract_dedup c
            ON a.competition_id = c.competition_id
           AND a.season_slug = c.season_slug
           AND a.club_key = c.club_key
           AND a.norm_player_id = c.norm_player_id
           AND a.observed_at = c.observed_at
        LEFT JOIN editions_by_season e
            ON a.competition_id = e.competition_id
           AND a.season_slug = e.season_slug
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    l.player_id,

    -- Attributes & metadata
    l.player_id_raw,
    l.player_slug,
    l.player_name,
    l.position,
    l.dob,
    l.age,
    l.height_cm,
    l.foot,
    l.nationality,
    l.market_value_eur,
    l.contract_until,
    l.contract_status,
    l.latest_competition_id,
    l.latest_edition_id,
    l.latest_season_slug,
    l.latest_edition_end_date,
    l.latest_club_id,
    l.latest_club_id_raw,
    l.latest_club_name,
    l.observed_at,
    l.observation_status,
    l.status_reason,

    -- Lineage
    l._batch_id AS _bronze_batch_id,
    l._ingested_at AS _bronze_ingested_at,
    l.source_body_hash AS _bronze_source_body_hash,
    l.raw_capture_id AS _bronze_raw_capture_id,
    l.source_capture_id AS _bronze_source_capture_id
FROM latest l
