-- silver.transfermarkt_squad_memberships — заявки игроков в клубы по изданиям турниров (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_squad_memberships).
-- last_write: 1 актуальная запись на (competition_id, edition_id, club_id, player_id).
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
        season_slug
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
dedup AS (
    SELECT *
    FROM (
        SELECT
            e.competition_id,
            e.edition_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT)
            END AS norm_club_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(s.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.player_id) AS BIGINT)
            END AS norm_player_id,
            s.league AS competition_id_raw,
            TRIM(s.season) AS norm_season_slug,
            s.club_id AS club_id_raw,
            s.player_id AS player_id_raw,
            s.club_name,
            s.player_slug,
            s.player_name,
            s.shirt_number,
            s.joined_at,
            s.signed_from_club_id,
            s.signed_from_club_name,
            s.signed_from_fee_text,
            s.signed_from_fee_eur,
            s.is_on_loan,
            s.loan_from_club_id,
            s.loan_from_club_name,
            s.loan_until,
            s.is_captain,
            s.injury_text,
            s.injury_return_date,
            s.nationality_secondary,
            s.observed_at,
            s.observation_status,
            s.status_reason,
            s.source_url,
            s._batch_id,
            s._ingested_at,
            s.source_body_hash,
            s.raw_capture_id,
            s.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY
                    e.competition_id,
                    e.edition_id,
                    CASE WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(s.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.player_id) AS BIGINT) END
                ORDER BY
                    s.observed_at DESC NULLS LAST,
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_squad_memberships s
        INNER JOIN editions_by_season e
            ON UPPER(TRIM(s.league)) = e.competition_id
           AND TRIM(s.season) = e.season_slug
        WHERE s.league IS NOT NULL
          AND TRIM(s.league) <> ''
          AND s.season IS NOT NULL
          AND TRIM(s.season) <> ''
          AND REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(s.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.competition_id,
    d.edition_id,
    d.norm_club_id AS club_id,
    d.norm_player_id AS player_id,

    -- Attributes & metadata
    d.competition_id_raw,
    d.norm_season_slug AS season_slug,
    d.club_id_raw,
    d.player_id_raw,
    d.club_name,
    d.player_slug,
    d.player_name,
    d.shirt_number,
    d.joined_at,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.signed_from_club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.signed_from_club_id) AS BIGINT)
    END AS signed_from_club_id,
    d.signed_from_club_id AS signed_from_club_id_raw,
    d.signed_from_club_name,
    d.signed_from_fee_text,
    d.signed_from_fee_eur,
    d.is_on_loan,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.loan_from_club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.loan_from_club_id) AS BIGINT)
    END AS loan_from_club_id,
    d.loan_from_club_id AS loan_from_club_id_raw,
    d.loan_from_club_name,
    d.loan_until,
    d.is_captain,
    d.injury_text,
    d.injury_return_date,
    d.nationality_secondary,
    d.observed_at,
    d.observation_status,
    d.status_reason,
    d.source_url,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.source_body_hash AS _bronze_source_body_hash,
    d.raw_capture_id AS _bronze_raw_capture_id,
    d.source_capture_id AS _bronze_source_capture_id
FROM dedup d
