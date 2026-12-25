-- silver.sofascore_player_profiles — сезонный срез профиля игрока SofaScore (решение 2А) (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_player_profiles).
-- Pure SELECT: DDL и _silver_created_at добавляет раннер (unpartitioned CREATE OR REPLACE).
WITH
base AS (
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
            WHEN REGEXP_LIKE(TRIM(player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(player_id) AS BIGINT)
        END AS resolved_player_id,
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}$') THEN TRIM(season)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{2}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 1, 2) || SUBSTR(TRIM(season), 4, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 6, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{4}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 8, 2)
            END,
            TRIM(season)
        ) AS resolved_season_slug
    FROM iceberg.bronze.sofascore_player_profile
    WHERE season IS NOT NULL
      AND TRIM(season) <> ''
),
staged AS (
    SELECT
        b.*,
        COALESCE(b.raw_league, 'SS-' || b.resolved_source_tournament_id, 'UNKNOWN') AS resolved_league
    FROM base b
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.resolved_league, s.bronze_season, s.resolved_player_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_league IS NOT NULL
          AND s.bronze_season IS NOT NULL
          AND s.resolved_player_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_league AS league,
    d.bronze_season,
    d.resolved_player_id AS player_id,

    -- Context
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Bio & Identity
    d.name AS player_name,
    d.first_name,
    d.last_name,
    d.short_name,
    d.slug,
    d.sofascore_id,
    d.position,
    CASE
        WHEN REGEXP_LIKE(TRIM(d.jersey_number), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.jersey_number) AS INTEGER)
    END AS jersey_number,
    d.jersey_number AS jersey_number_raw,
    TRY_CAST(d.shirt_number AS INTEGER) AS shirt_number,
    TRY_CAST(COALESCE(d.height_cm, d.height) AS INTEGER) AS height_cm,
    d.weight AS weight_kg,
    COALESCE(NULLIF(TRIM(d.preferred_foot), ''), d.community_suggested_properties_preferred_foot) AS preferred_foot,
    COALESCE(
        TRY_CAST(NULLIF(TRIM(d.date_of_birth), '') AS DATE),
        CASE
            WHEN REGEXP_LIKE(TRIM(d.date_of_birth), '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ]')
                THEN TRY_CAST(SUBSTR(TRIM(d.date_of_birth), 1, 10) AS DATE)
        END,
        CASE
            WHEN d.date_of_birth_timestamp BETWEEN -62135596800 AND 253402300799
                THEN CAST(FROM_UNIXTIME(CAST(d.date_of_birth_timestamp AS DOUBLE)) AT TIME ZONE 'UTC' AS DATE)
        END
    ) AS date_of_birth,
    d.date_of_birth AS date_of_birth_raw,
    d.date_of_birth_timestamp,
    CASE
        WHEN d.date_of_death_timestamp >= -9223372036854775808.0e0
         AND d.date_of_death_timestamp < 9223372036854775808.0e0
         AND d.date_of_death_timestamp = FLOOR(d.date_of_death_timestamp)
            THEN TRY_CAST(d.date_of_death_timestamp AS BIGINT)
    END AS date_of_death_timestamp,
    d.gender,
    d.underage,
    d.retired,
    d.deceased,
    d.disabled,
    d.user_count,
    COALESCE(NULLIF(TRIM(d.country_alpha2), ''), d.country_code) AS country_alpha2,
    d.country_alpha3,
    COALESCE(
        NULLIF(TRIM(d.country_name), ''),
        NULLIF(TRIM(d.nationality), ''),
        d.community_suggested_properties_country
    ) AS country_name,
    d.country_slug,

    -- Current team & Contract
    COALESCE(d.current_team_id, d.team_id) AS current_team_id,
    COALESCE(NULLIF(TRIM(d.current_team_name), ''), d.team_name) AS current_team_name,
    d.team_short_name AS current_team_short_name,
    d.team_slug AS current_team_slug,
    d.team_country_alpha2 AS current_team_country_alpha2,
    d.team_country_name AS current_team_country_name,
    CASE
        WHEN d.team_tournament_id >= -9223372036854775808.0e0
         AND d.team_tournament_id < 9223372036854775808.0e0
         AND d.team_tournament_id = FLOOR(d.team_tournament_id)
            THEN TRY_CAST(d.team_tournament_id AS BIGINT)
    END AS current_team_tournament_id,
    d.team_tournament_name AS current_team_tournament_name,
    CASE
        WHEN d.team_primary_unique_tournament_id >= -9223372036854775808.0e0
         AND d.team_primary_unique_tournament_id < 9223372036854775808.0e0
         AND d.team_primary_unique_tournament_id = FLOOR(d.team_primary_unique_tournament_id)
            THEN TRY_CAST(d.team_primary_unique_tournament_id AS BIGINT)
    END AS current_team_primary_unique_tournament_id,
    d.team_primary_unique_tournament_name AS current_team_primary_unique_tournament_name,
    CASE
        WHEN d.team_parent_team_id >= -9223372036854775808.0e0
         AND d.team_parent_team_id < 9223372036854775808.0e0
         AND d.team_parent_team_id = FLOOR(d.team_parent_team_id)
            THEN TRY_CAST(d.team_parent_team_id AS BIGINT)
    END AS current_team_parent_team_id,
    d.team_parent_team_name AS current_team_parent_team_name,
    d.proposed_market_value,
    d.proposed_market_value_raw,
    CASE
        WHEN d.contract_until_timestamp >= -9223372036854775808.0e0
         AND d.contract_until_timestamp < 9223372036854775808.0e0
         AND d.contract_until_timestamp = FLOOR(d.contract_until_timestamp)
            THEN TRY_CAST(d.contract_until_timestamp AS BIGINT)
    END AS contract_until_timestamp,
    CASE
        WHEN d.contract_until_timestamp BETWEEN -62135596800 AND 253402300799
            THEN CAST(FROM_UNIXTIME(d.contract_until_timestamp) AT TIME ZONE 'UTC' AS DATE)
    END AS contract_until_date,

    -- Injury & Manager
    CASE
        WHEN d.injury_id >= -9223372036854775808.0e0
         AND d.injury_id < 9223372036854775808.0e0
         AND d.injury_id = FLOOR(d.injury_id)
            THEN TRY_CAST(d.injury_id AS BIGINT)
    END AS injury_id,
    d.injury_status,
    d.injury_reason,
    CASE
        WHEN d.injury_start_date_timestamp >= -9223372036854775808.0e0
         AND d.injury_start_date_timestamp < 9223372036854775808.0e0
         AND d.injury_start_date_timestamp = FLOOR(d.injury_start_date_timestamp)
            THEN TRY_CAST(d.injury_start_date_timestamp AS BIGINT)
    END AS injury_start_date_timestamp,
    CASE
        WHEN d.injury_update_date_timestamp >= -9223372036854775808.0e0
         AND d.injury_update_date_timestamp < 9223372036854775808.0e0
         AND d.injury_update_date_timestamp = FLOOR(d.injury_update_date_timestamp)
            THEN TRY_CAST(d.injury_update_date_timestamp AS BIGINT)
    END AS injury_update_date_timestamp,
    CASE
        WHEN d.injury_end_date_timestamp >= -9223372036854775808.0e0
         AND d.injury_end_date_timestamp < 9223372036854775808.0e0
         AND d.injury_end_date_timestamp = FLOOR(d.injury_end_date_timestamp)
            THEN TRY_CAST(d.injury_end_date_timestamp AS BIGINT)
    END AS injury_end_date_timestamp,
    d.injury_expected_return,
    CASE
        WHEN d.injury_expected_return_date_data_year >= -2147483648
         AND d.injury_expected_return_date_data_year <= 2147483647
         AND d.injury_expected_return_date_data_year = FLOOR(d.injury_expected_return_date_data_year)
            THEN TRY_CAST(d.injury_expected_return_date_data_year AS INTEGER)
    END AS injury_expected_return_year,
    CASE
        WHEN d.injury_expected_return_date_data_month >= -2147483648
         AND d.injury_expected_return_date_data_month <= 2147483647
         AND d.injury_expected_return_date_data_month = FLOOR(d.injury_expected_return_date_data_month)
            THEN TRY_CAST(d.injury_expected_return_date_data_month AS INTEGER)
    END AS injury_expected_return_month,
    CASE
        WHEN d.manager_id >= -9223372036854775808.0e0
         AND d.manager_id < 9223372036854775808.0e0
         AND d.manager_id = FLOOR(d.manager_id)
            THEN TRY_CAST(d.manager_id AS BIGINT)
    END AS manager_id,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
