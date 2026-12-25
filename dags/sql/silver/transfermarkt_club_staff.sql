-- silver.transfermarkt_club_staff — штаб клубов Transfermarkt (8 отделов) (#2850, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_club_staff).
-- revisioned: оконное LAG()-сжатие смены состояний с сохранением возвратов A->B->A;
-- appointed_date не входит в natural_key (nullable атрибут вектора состояния LAG()).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT
        norm_club_id AS club_id,
        norm_person_id AS person_id,
        norm_section AS section,
        norm_role AS role,
        observed_at,
        club_id AS club_id_raw,
        person_id AS person_id_raw,
        person_slug,
        name AS person_name,
        appointed_date,
        observed_day,
        observation_status,
        status_reason,
        source_url,
        _batch_id,
        _ingested_at,
        source_body_hash,
        raw_capture_id,
        source_capture_id
    FROM (
        SELECT
            CASE
                WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT)
            END AS norm_club_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.person_id) AS BIGINT)
            END AS norm_person_id,
            TRIM(s.section) AS norm_section,
            TRIM(s.role) AS norm_role,
            s.observed_at,
            s.club_id,
            s.person_id,
            s.person_slug,
            s.name,
            s.appointed_date,
            s.observed_day,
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
                    CASE WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.person_id) AS BIGINT) END,
                    TRIM(s.section),
                    TRIM(s.role),
                    s.observed_at
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_club_staff_observations s
        WHERE s.section IS NOT NULL
          AND TRIM(s.section) <> ''
          AND s.role IS NOT NULL
          AND TRIM(s.role) <> ''
          AND s.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.person_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
lagged AS (
    SELECT
        d.*,
        LAG(d.observed_at) OVER w AS prev_observed_at,
        LAG(d.person_slug) OVER w AS prev_person_slug,
        LAG(d.person_name) OVER w AS prev_person_name,
        LAG(d.appointed_date) OVER w AS prev_appointed_date,
        LAG(d.observation_status) OVER w AS prev_observation_status,
        LAG(d.status_reason) OVER w AS prev_status_reason
    FROM dedup d
    WINDOW w AS (
        PARTITION BY d.club_id, d.person_id, d.section, d.role
        ORDER BY d.observed_at ASC
    )
),
flagged AS (
    SELECT
        l.*,
        CASE
            WHEN l.prev_observed_at IS NULL
              OR l.person_slug IS DISTINCT FROM l.prev_person_slug
              OR l.person_name IS DISTINCT FROM l.prev_person_name
              OR l.appointed_date IS DISTINCT FROM l.prev_appointed_date
              OR l.observation_status IS DISTINCT FROM l.prev_observation_status
              OR l.status_reason IS DISTINCT FROM l.prev_status_reason
            THEN 1
            ELSE 0
        END AS is_new_state
    FROM lagged l
),
runs AS (
    SELECT
        f.*,
        SUM(f.is_new_state) OVER (
            PARTITION BY f.club_id, f.person_id, f.section, f.role
            ORDER BY f.observed_at ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS state_run
    FROM flagged f
),
collapsed AS (
    SELECT
        r.*,
        MIN(r.observed_at) OVER w AS first_observed_at,
        MAX(r.observed_at) OVER w AS last_observed_at,
        CAST(COUNT(*) OVER w AS BIGINT) AS observation_count,
        ROW_NUMBER() OVER (
            PARTITION BY r.club_id, r.person_id, r.section, r.role, r.state_run
            ORDER BY
                r.observed_at DESC,
                r._ingested_at DESC NULLS LAST,
                r._batch_id DESC NULLS LAST,
                r.source_body_hash DESC NULLS LAST
        ) AS run_rn
    FROM runs r
    WINDOW w AS (
        PARTITION BY r.club_id, r.person_id, r.section, r.role, r.state_run
    )
)
SELECT
    -- Identity
    c.club_id,
    c.person_id,
    c.section,
    c.role,
    c.first_observed_at,

    -- Interval bounds
    c.last_observed_at,
    c.observation_count,

    -- Attributes & metadata
    c.club_id_raw,
    c.person_id_raw,
    c.person_slug,
    c.person_name,
    c.appointed_date,
    c.observed_day,
    c.observation_status,
    c.status_reason,
    c.source_url,

    -- Lineage
    c._batch_id AS _bronze_batch_id,
    c._ingested_at AS _bronze_ingested_at,
    c.source_body_hash AS _bronze_source_body_hash,
    c.raw_capture_id AS _bronze_raw_capture_id,
    c.source_capture_id AS _bronze_source_capture_id
FROM collapsed c
WHERE c.run_rn = 1
