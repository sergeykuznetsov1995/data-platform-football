-- silver.transfermarkt_player_observations — история состояний атрибутов и контракта игрока (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_player_observations).
-- Слияние 1:1 attribute + contract + оконное LAG()-сжатие смены состояний с сохранением возвратов A->B->A.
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
attr_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(a.league)) AS competition_id,
            TRIM(a.season) AS season_slug,
            CASE
                WHEN REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.club_id) AS BIGINT)
            END AS norm_club_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT)
            END AS norm_player_id,
            a.*,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(a.league)),
                    TRIM(a.season),
                    CASE WHEN REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT) END,
                    a.observed_at
                ORDER BY
                    a._ingested_at DESC NULLS LAST,
                    a._batch_id DESC NULLS LAST,
                    a.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_player_attribute_observations a
        WHERE a.league IS NOT NULL
          AND TRIM(a.league) <> ''
          AND a.season IS NOT NULL
          AND TRIM(a.season) <> ''
          AND a.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(a.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')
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
            CASE
                WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT)
            END AS norm_club_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT)
            END AS norm_player_id,
            c.observed_at,
            c.contract_until,
            c.contract_status,
            c.observation_status AS contract_observation_status,
            c.status_reason AS contract_status_reason,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(c.league)),
                    TRIM(c.season),
                    CASE WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT) END,
                    c.observed_at
                ORDER BY
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_player_contract_observations c
        WHERE c.league IS NOT NULL
          AND TRIM(c.league) <> ''
          AND c.season IS NOT NULL
          AND TRIM(c.season) <> ''
          AND c.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
merged AS (
    SELECT
        e.competition_id,
        e.edition_id,
        a.norm_club_id AS club_id,
        a.norm_player_id AS player_id,
        a.observed_at,
        a.league AS competition_id_raw,
        a.season_slug,
        a.club_id AS club_id_raw,
        a.player_id AS player_id_raw,
        a.club_name,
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
        a.observation_status,
        a.status_reason,
        c.contract_observation_status,
        c.contract_status_reason,
        a.source_url,
        a._batch_id,
        a._ingested_at,
        a.source_body_hash,
        a.raw_capture_id,
        a.source_capture_id
    FROM attr_dedup a
    INNER JOIN editions_by_season e
        ON a.competition_id = e.competition_id
       AND a.season_slug = e.season_slug
    LEFT JOIN contract_dedup c
        ON a.competition_id = c.competition_id
       AND a.season_slug = c.season_slug
       AND a.norm_club_id = c.norm_club_id
       AND a.norm_player_id = c.norm_player_id
       AND a.observed_at = c.observed_at
),
lagged AS (
    SELECT
        m.*,
        LAG(m.observed_at) OVER w AS prev_observed_at,
        LAG(m.club_name) OVER w AS prev_club_name,
        LAG(m.player_slug) OVER w AS prev_player_slug,
        LAG(m.player_name) OVER w AS prev_player_name,
        LAG(m.position) OVER w AS prev_position,
        LAG(m.dob) OVER w AS prev_dob,
        LAG(m.age) OVER w AS prev_age,
        LAG(m.height_cm) OVER w AS prev_height_cm,
        LAG(m.foot) OVER w AS prev_foot,
        LAG(m.nationality) OVER w AS prev_nationality,
        LAG(m.market_value_eur) OVER w AS prev_market_value_eur,
        LAG(m.contract_until) OVER w AS prev_contract_until,
        LAG(m.contract_status) OVER w AS prev_contract_status,
        LAG(m.observation_status) OVER w AS prev_observation_status,
        LAG(m.status_reason) OVER w AS prev_status_reason,
        LAG(m.contract_observation_status) OVER w AS prev_contract_observation_status,
        LAG(m.contract_status_reason) OVER w AS prev_contract_status_reason
    FROM merged m
    WINDOW w AS (
        PARTITION BY m.competition_id, m.edition_id, m.club_id, m.player_id
        ORDER BY m.observed_at ASC
    )
),
flagged AS (
    SELECT
        l.*,
        CASE
            WHEN l.prev_observed_at IS NULL
              OR l.club_name IS DISTINCT FROM l.prev_club_name
              OR l.player_slug IS DISTINCT FROM l.prev_player_slug
              OR l.player_name IS DISTINCT FROM l.prev_player_name
              OR l.position IS DISTINCT FROM l.prev_position
              OR l.dob IS DISTINCT FROM l.prev_dob
              OR l.age IS DISTINCT FROM l.prev_age
              OR l.height_cm IS DISTINCT FROM l.prev_height_cm
              OR l.foot IS DISTINCT FROM l.prev_foot
              OR l.nationality IS DISTINCT FROM l.prev_nationality
              OR l.market_value_eur IS DISTINCT FROM l.prev_market_value_eur
              OR l.contract_until IS DISTINCT FROM l.prev_contract_until
              OR l.contract_status IS DISTINCT FROM l.prev_contract_status
              OR l.observation_status IS DISTINCT FROM l.prev_observation_status
              OR l.status_reason IS DISTINCT FROM l.prev_status_reason
              OR l.contract_observation_status IS DISTINCT FROM l.prev_contract_observation_status
              OR l.contract_status_reason IS DISTINCT FROM l.prev_contract_status_reason
            THEN 1
            ELSE 0
        END AS is_new_state
    FROM lagged l
),
runs AS (
    SELECT
        f.*,
        SUM(f.is_new_state) OVER (
            PARTITION BY f.competition_id, f.edition_id, f.club_id, f.player_id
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
            PARTITION BY r.competition_id, r.edition_id, r.club_id, r.player_id, r.state_run
            ORDER BY
                r.observed_at DESC,
                r._ingested_at DESC NULLS LAST,
                r._batch_id DESC NULLS LAST,
                r.source_body_hash DESC NULLS LAST
        ) AS run_rn
    FROM runs r
    WINDOW w AS (
        PARTITION BY r.competition_id, r.edition_id, r.club_id, r.player_id, r.state_run
    )
)
SELECT
    -- Identity
    c.competition_id,
    c.edition_id,
    c.club_id,
    c.player_id,
    c.first_observed_at,

    -- Interval bounds
    c.last_observed_at,
    c.observation_count,

    -- Attributes & metadata
    c.competition_id_raw,
    c.season_slug,
    c.club_id_raw,
    c.player_id_raw,
    c.club_name,
    c.player_slug,
    c.player_name,
    c.position,
    c.dob,
    c.age,
    c.height_cm,
    c.foot,
    c.nationality,
    c.market_value_eur,
    c.contract_until,
    c.contract_status,
    c.observation_status,
    c.status_reason,
    c.contract_observation_status,
    c.contract_status_reason,
    c.source_url,

    -- Lineage
    c._batch_id AS _bronze_batch_id,
    c._ingested_at AS _bronze_ingested_at,
    c.source_body_hash AS _bronze_source_body_hash,
    c.raw_capture_id AS _bronze_raw_capture_id,
    c.source_capture_id AS _bronze_source_capture_id
FROM collapsed c
WHERE c.run_rn = 1
