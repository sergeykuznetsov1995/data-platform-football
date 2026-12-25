-- silver.transfermarkt_transfer_events — трансферные события игроков Transfermarkt (#2849, эпик #2847).
-- Схема-истина: configs/medallion/transfermarkt_silver/core_schema.yaml (tables.transfermarkt_transfer_events).
-- transfer_id строго VARCHAR (64-символьный SHA-256 hex). fee_eur = 0 только для явного free transfer.
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
dedup AS (
    SELECT *
    FROM (
        SELECT
            TRIM(t.transfer_id) AS norm_transfer_id,
            CASE
                WHEN REGEXP_LIKE(TRIM(t.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(t.player_id) AS BIGINT)
            END AS norm_player_id,
            COALESCE(t.is_loan_end, FALSE) AS norm_is_loan_end,
            COALESCE(t.is_upcoming, FALSE) AS norm_is_upcoming,
            LOWER(TRIM(COALESCE(t.fee_text, ''))) AS fee_text_norm,
            t.*,
            ROW_NUMBER() OVER (
                PARTITION BY TRIM(t.transfer_id)
                ORDER BY
                    t.observed_at DESC NULLS LAST,
                    t._ingested_at DESC NULLS LAST,
                    t._batch_id DESC NULLS LAST,
                    t.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.transfermarkt_transfer_events t
        WHERE t.transfer_id IS NOT NULL
          AND TRIM(t.transfer_id) <> ''
          AND REGEXP_LIKE(TRIM(t.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(t.player_id) AS BIGINT) IS NOT NULL
    ) ranked
    WHERE rn = 1
),
classified AS (
    SELECT
        d.*,
        CASE
            WHEN d.norm_is_loan_end OR d.fee_text_norm LIKE 'end of loan%' THEN 'loan_end'
            WHEN d.fee_text_norm LIKE '%loan%' THEN 'loan'
            WHEN d.fee_text_norm = 'free transfer'
              OR d.fee_text_norm LIKE 'free transfer%'
              OR d.fee_text_norm = 'free'
            THEN 'free'
            WHEN d.fee_text_norm LIKE '%draft%' THEN 'draft'
            WHEN d.fee_text_norm LIKE '%undisclosed%' THEN 'undisclosed'
            WHEN d.fee_eur IS NOT NULL AND d.fee_eur > 0 THEN 'paid'
            ELSE 'unknown'
        END AS derived_fee_kind
    FROM dedup d
)
SELECT
    -- Identity
    c.norm_transfer_id AS transfer_id,

    -- Attributes & metadata
    c.norm_player_id AS player_id,
    c.player_id AS player_id_raw,
    c.transfer_date,
    c.event_season,
    CASE
        WHEN REGEXP_LIKE(TRIM(c.from_club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.from_club_id) AS BIGINT)
    END AS from_club_id,
    c.from_club_id AS from_club_id_raw,
    c.from_club_name,
    c.from_is_special,
    c.from_country_flag,
    c.from_country_id,
    CASE
        WHEN REGEXP_LIKE(TRIM(c.to_club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.to_club_id) AS BIGINT)
    END AS to_club_id,
    c.to_club_id AS to_club_id_raw,
    c.to_club_name,
    c.to_is_special,
    c.to_country_flag,
    c.to_country_id,
    c.norm_is_loan_end AS is_loan_end,
    c.norm_is_upcoming AS is_upcoming,
    c.derived_fee_kind AS fee_kind,
    CASE
        WHEN c.derived_fee_kind = 'free' THEN CAST(0 AS BIGINT)
        WHEN c.derived_fee_kind IN ('undisclosed', 'unknown') THEN CAST(NULL AS BIGINT)
        ELSE c.fee_eur
    END AS fee_eur,
    c.fee_text,
    c.market_value_eur,
    c.observed_at,
    c.observation_status,
    c.status_reason,
    c.source_url,

    -- Lineage
    c._batch_id AS _bronze_batch_id,
    c._ingested_at AS _bronze_ingested_at,
    c.source_body_hash AS _bronze_source_body_hash,
    c.raw_capture_id AS _bronze_raw_capture_id,
    c.source_capture_id AS _bronze_source_capture_id
FROM classified c
