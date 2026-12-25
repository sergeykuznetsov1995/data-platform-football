-- silver.transfermarkt_clubs — сводный справочник клубов Transfermarkt (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_clubs).
-- Объединяет профили клубов с вселенной клубов из составов, трансферов и тренерских стинтов.
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
profile_clubs AS (
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(p.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(p.club_id) AS BIGINT)
            END AS club_id,
            p.club_id AS club_id_raw,
            p.name AS profile_name,
            p.short_name,
            p.abbreviation,
            p.club_code,
            p.official_name,
            p.url,
            p.image,
            p.address_line_1,
            p.address_line_2,
            p.address_line_3,
            CASE
                WHEN REGEXP_LIKE(TRIM(p.country_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(p.country_id) AS BIGINT)
            END AS country_id,
            p.country_id AS country_id_raw,
            p.colors,
            p.is_national_team,
            TRUE AS has_club_profile,
            'club_profile' AS club_origin,
            1 AS source_priority,
            p.observed_at,
            p.observation_status,
            p.status_reason,
            p.source_url,
            p._batch_id,
            p._ingested_at,
            p.source_body_hash,
            p.raw_capture_id,
            p.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY CASE
                    WHEN REGEXP_LIKE(TRIM(p.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(p.club_id) AS BIGINT)
                END
                ORDER BY
                    p.observed_at DESC NULLS LAST,
                    p._ingested_at DESC NULLS LAST,
                    p._batch_id DESC NULLS LAST,
                    p.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_club_profile_observations p
        WHERE REGEXP_LIKE(TRIM(p.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(p.club_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
squad_clubs AS (
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT)
            END AS club_id,
            s.club_id AS club_id_raw,
            s.club_name,
            s.observed_at,
            s._batch_id,
            s._ingested_at,
            s.source_body_hash,
            s.raw_capture_id,
            s.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY CASE
                    WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT)
                END
                ORDER BY
                    CASE WHEN NULLIF(TRIM(s.club_name), '') IS NOT NULL THEN 0 ELSE 1 END ASC,
                    s.observed_at DESC NULLS LAST,
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_squad_memberships s
        WHERE REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
transfer_endpoints AS (
    SELECT
        t.from_club_id AS club_id_raw,
        t.from_club_name AS club_name,
        1 AS club_role,
        t.observed_at,
        t._batch_id,
        t._ingested_at,
        t.source_body_hash,
        t.raw_capture_id,
        t.source_capture_id
    FROM iceberg.bronze.transfermarkt_transfer_events t
    WHERE REGEXP_LIKE(TRIM(t.from_club_id), '^-?[0-9]+$')
      AND TRY_CAST(TRIM(t.from_club_id) AS BIGINT) IS NOT NULL
    UNION ALL
    SELECT
        t.to_club_id AS club_id_raw,
        t.to_club_name AS club_name,
        2 AS club_role,
        t.observed_at,
        t._batch_id,
        t._ingested_at,
        t.source_body_hash,
        t.raw_capture_id,
        t.source_capture_id
    FROM iceberg.bronze.transfermarkt_transfer_events t
    WHERE REGEXP_LIKE(TRIM(t.to_club_id), '^-?[0-9]+$')
      AND TRY_CAST(TRIM(t.to_club_id) AS BIGINT) IS NOT NULL
),
transfer_clubs AS (
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(te.club_id_raw), '^-?[0-9]+$') THEN TRY_CAST(TRIM(te.club_id_raw) AS BIGINT)
            END AS club_id,
            te.club_id_raw,
            te.club_name,
            te.observed_at,
            te._batch_id,
            te._ingested_at,
            te.source_body_hash,
            te.raw_capture_id,
            te.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY CASE
                    WHEN REGEXP_LIKE(TRIM(te.club_id_raw), '^-?[0-9]+$') THEN TRY_CAST(TRIM(te.club_id_raw) AS BIGINT)
                END
                ORDER BY
                    CASE WHEN NULLIF(TRIM(te.club_name), '') IS NOT NULL THEN 0 ELSE 1 END ASC,
                    te.observed_at DESC NULLS LAST,
                    te._ingested_at DESC NULLS LAST,
                    te._batch_id DESC NULLS LAST,
                    te.source_body_hash DESC NULLS LAST,
                    te.club_role ASC
            ) AS rn
        FROM transfer_endpoints te
    ) ranked
    WHERE rn = 1
),
coach_clubs AS (
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT)
            END AS club_id,
            c.club_id AS club_id_raw,
            c.observed_at,
            c._batch_id,
            c._ingested_at,
            c.source_body_hash,
            c.raw_capture_id,
            c.source_capture_id,
            ROW_NUMBER() OVER (
                PARTITION BY CASE
                    WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT)
                END
                ORDER BY
                    c.observed_at DESC NULLS LAST,
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_coach_stints c
        WHERE REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.club_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
combined AS (
    SELECT
        club_id,
        club_id_raw,
        profile_name,
        short_name,
        abbreviation,
        club_code,
        official_name,
        url,
        image,
        address_line_1,
        address_line_2,
        address_line_3,
        country_id,
        country_id_raw,
        colors,
        is_national_team,
        has_club_profile,
        club_origin,
        source_priority,
        observed_at,
        observation_status,
        status_reason,
        source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM profile_clubs
    UNION ALL
    SELECT
        club_id,
        club_id_raw,
        CAST(NULL AS VARCHAR) AS profile_name,
        CAST(NULL AS VARCHAR) AS short_name,
        CAST(NULL AS VARCHAR) AS abbreviation,
        CAST(NULL AS VARCHAR) AS club_code,
        CAST(NULL AS VARCHAR) AS official_name,
        CAST(NULL AS VARCHAR) AS url,
        CAST(NULL AS VARCHAR) AS image,
        CAST(NULL AS VARCHAR) AS address_line_1,
        CAST(NULL AS VARCHAR) AS address_line_2,
        CAST(NULL AS VARCHAR) AS address_line_3,
        CAST(NULL AS BIGINT) AS country_id,
        CAST(NULL AS VARCHAR) AS country_id_raw,
        CAST(NULL AS VARCHAR) AS colors,
        CAST(NULL AS BOOLEAN) AS is_national_team,
        FALSE AS has_club_profile,
        'squad_memberships' AS club_origin,
        2 AS source_priority,
        observed_at,
        CAST(NULL AS VARCHAR) AS observation_status,
        CAST(NULL AS VARCHAR) AS status_reason,
        CAST(NULL AS VARCHAR) AS source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM squad_clubs
    UNION ALL
    SELECT
        club_id,
        club_id_raw,
        CAST(NULL AS VARCHAR) AS profile_name,
        CAST(NULL AS VARCHAR) AS short_name,
        CAST(NULL AS VARCHAR) AS abbreviation,
        CAST(NULL AS VARCHAR) AS club_code,
        CAST(NULL AS VARCHAR) AS official_name,
        CAST(NULL AS VARCHAR) AS url,
        CAST(NULL AS VARCHAR) AS image,
        CAST(NULL AS VARCHAR) AS address_line_1,
        CAST(NULL AS VARCHAR) AS address_line_2,
        CAST(NULL AS VARCHAR) AS address_line_3,
        CAST(NULL AS BIGINT) AS country_id,
        CAST(NULL AS VARCHAR) AS country_id_raw,
        CAST(NULL AS VARCHAR) AS colors,
        CAST(NULL AS BOOLEAN) AS is_national_team,
        FALSE AS has_club_profile,
        'transfer_events' AS club_origin,
        3 AS source_priority,
        observed_at,
        CAST(NULL AS VARCHAR) AS observation_status,
        CAST(NULL AS VARCHAR) AS status_reason,
        CAST(NULL AS VARCHAR) AS source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM transfer_clubs
    UNION ALL
    SELECT
        club_id,
        club_id_raw,
        CAST(NULL AS VARCHAR) AS profile_name,
        CAST(NULL AS VARCHAR) AS short_name,
        CAST(NULL AS VARCHAR) AS abbreviation,
        CAST(NULL AS VARCHAR) AS club_code,
        CAST(NULL AS VARCHAR) AS official_name,
        CAST(NULL AS VARCHAR) AS url,
        CAST(NULL AS VARCHAR) AS image,
        CAST(NULL AS VARCHAR) AS address_line_1,
        CAST(NULL AS VARCHAR) AS address_line_2,
        CAST(NULL AS VARCHAR) AS address_line_3,
        CAST(NULL AS BIGINT) AS country_id,
        CAST(NULL AS VARCHAR) AS country_id_raw,
        CAST(NULL AS VARCHAR) AS colors,
        CAST(NULL AS BOOLEAN) AS is_national_team,
        FALSE AS has_club_profile,
        'coach_stints' AS club_origin,
        4 AS source_priority,
        observed_at,
        CAST(NULL AS VARCHAR) AS observation_status,
        CAST(NULL AS VARCHAR) AS status_reason,
        CAST(NULL AS VARCHAR) AS source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM coach_clubs
),
winner AS (
    SELECT *
    FROM (
        SELECT
            cb.*,
            ROW_NUMBER() OVER (
                PARTITION BY cb.club_id
                ORDER BY
                    cb.has_club_profile DESC,
                    cb.observed_at DESC NULLS LAST,
                    cb._ingested_at DESC NULLS LAST,
                    cb._batch_id DESC NULLS LAST,
                    cb.source_priority ASC,
                    cb.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM combined cb
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    w.club_id,

    -- Attributes & metadata
    w.club_id_raw,
    COALESCE(
        NULLIF(TRIM(w.profile_name), ''),
        NULLIF(TRIM(s.club_name), ''),
        NULLIF(TRIM(t.club_name), '')
    ) AS name,
    w.short_name,
    w.abbreviation,
    w.club_code,
    w.official_name,
    w.url,
    w.image,
    w.address_line_1,
    w.address_line_2,
    w.address_line_3,
    w.country_id,
    w.country_id_raw,
    w.colors,
    w.is_national_team,
    w.has_club_profile,
    w.club_origin,
    w.observed_at,
    w.observation_status,
    w.status_reason,
    w.source_url,

    -- Lineage
    w._batch_id AS _bronze_batch_id,
    w._ingested_at AS _bronze_ingested_at,
    w.source_body_hash AS _bronze_source_body_hash,
    w.raw_capture_id AS _bronze_raw_capture_id,
    w.source_capture_id AS _bronze_source_capture_id
FROM winner w
LEFT JOIN squad_clubs s
    ON s.club_id = w.club_id
LEFT JOIN transfer_clubs t
    ON t.club_id = w.club_id
