-- silver.sofascore_referee_profiles — сезонный срез профиля судьи SofaScore (решение 2А) (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_referee_profiles).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
staged AS (
    SELECT
        *,
        season AS bronze_season,
        NULLIF(TRIM(source_tournament_id), '') AS raw_source_tournament_id,
        NULLIF(TRIM(source_season_id), '') AS raw_source_season_id,
        NULLIF(TRIM(league), '') AS raw_league,
        COALESCE(
            NULLIF(TRIM(source_tournament_id), ''),
            NULLIF(regexp_extract(COALESCE(TRIM(league), ''), '^SS-([0-9]+)$', 1), ''),
            CASE NULLIF(TRIM(league), '')
                WHEN 'BEL-Pro League' THEN '38'
                WHEN 'ENG-Premier League' THEN '17'
                WHEN 'ESP-La Liga' THEN '8'
                WHEN 'FRA-Ligue 1' THEN '34'
                WHEN 'FRA-Ligue 2' THEN '182'
                WHEN 'GER-2. Bundesliga' THEN '44'
                WHEN 'GER-Bundesliga' THEN '35'
                WHEN 'INT-Africa Cup of Nations' THEN '270'
                WHEN 'INT-Copa America' THEN '133'
                WHEN 'INT-European Championship' THEN '1'
                WHEN 'INT-World Cup' THEN '16'
                WHEN 'ITA-Serie A' THEN '23'
                WHEN 'ITA-Serie B' THEN '53'
                WHEN 'NED-Eredivisie' THEN '37'
                WHEN 'POL-Ekstraklasa' THEN '202'
                WHEN 'POR-Liga Portugal' THEN '238'
                WHEN 'RUS-Premier League' THEN '203'
                WHEN 'TUR-Süper Lig' THEN '52'
            END
        ) AS resolved_source_tournament_id,
        NULLIF(TRIM(source_season_id), '') AS resolved_source_season_id,
        CASE
            WHEN REGEXP_LIKE(TRIM(requested_referee_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(requested_referee_id) AS BIGINT)
        END AS resolved_requested_referee_id,
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}$') THEN TRIM(season)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{2}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 1, 2) || SUBSTR(TRIM(season), 4, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 6, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{4}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 8, 2)
            END,
            TRIM(season)
        ) AS resolved_season_slug
    FROM iceberg.bronze.sofascore_referee_profile
    WHERE season IS NOT NULL
      AND TRIM(season) <> ''
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.resolved_source_tournament_id, s.resolved_source_season_id, s.resolved_requested_referee_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_source_tournament_id IS NOT NULL
          AND s.resolved_source_season_id IS NOT NULL
          AND s.resolved_requested_referee_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_requested_referee_id AS requested_referee_id,

    -- Context
    COALESCE(d.raw_league, 'SS-' || d.resolved_source_tournament_id, 'UNKNOWN') AS league,
    d.bronze_season,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Observed referee attributes
    COALESCE(
        CASE
            WHEN REGEXP_LIKE(TRIM(d.referee_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.referee_id) AS BIGINT)
        END,
        d.id
    ) AS referee_id,
    d.referee_id AS referee_id_raw,
    d.name,
    d.slug,
    d.country_alpha2,
    d.country_name,
    TRY_CAST(d.games AS INTEGER) AS games,
    TRY_CAST(d.yellow_cards AS INTEGER) AS yellow_cards,
    TRY_CAST(d.red_cards AS INTEGER) AS red_cards,
    TRY_CAST(d.yellow_red_cards AS INTEGER) AS yellow_red_cards,
    CASE
        WHEN d.date_of_birth_timestamp >= -9223372036854775808.0e0
         AND d.date_of_birth_timestamp < 9223372036854775808.0e0
         AND d.date_of_birth_timestamp = FLOOR(d.date_of_birth_timestamp)
            THEN TRY_CAST(d.date_of_birth_timestamp AS BIGINT)
    END AS date_of_birth_timestamp,
    CASE
        WHEN d.date_of_birth_timestamp BETWEEN -62135596800 AND 253402300799
            THEN CAST(FROM_UNIXTIME(d.date_of_birth_timestamp) AT TIME ZONE 'UTC' AS DATE)
    END AS date_of_birth,
    CASE
        WHEN d.first_league_debut_timestamp >= -9223372036854775808.0e0
         AND d.first_league_debut_timestamp < 9223372036854775808.0e0
         AND d.first_league_debut_timestamp = FLOOR(d.first_league_debut_timestamp)
            THEN TRY_CAST(d.first_league_debut_timestamp AS BIGINT)
    END AS first_league_debut_timestamp,
    CASE
        WHEN d.first_league_debut_timestamp BETWEEN -62135596800 AND 253402300799
            THEN CAST(FROM_UNIXTIME(d.first_league_debut_timestamp) AT TIME ZONE 'UTC' AS DATE)
    END AS first_league_debut_date,
    d.underage,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
