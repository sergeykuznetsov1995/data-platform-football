-- silver.sofascore_season_teams — одна команда-участник сезона турнира SofaScore (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_season_teams).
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
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(team_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(team_id) AS BIGINT)
            END,
            id
        ) AS resolved_team_id,
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}$') THEN TRIM(season)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{2}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 1, 2) || SUBSTR(TRIM(season), 4, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 6, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{4}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 8, 2)
            END,
            TRIM(season)
        ) AS resolved_season_slug
    FROM iceberg.bronze.sofascore_participants
    WHERE season IS NOT NULL
      AND TRIM(season) <> ''
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.resolved_source_tournament_id, s.resolved_source_season_id, s.resolved_team_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_source_tournament_id IS NOT NULL
          AND s.resolved_source_season_id IS NOT NULL
          AND s.resolved_team_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_team_id AS team_id,

    -- Context
    COALESCE(d.raw_league, 'SS-' || d.resolved_source_tournament_id, 'UNKNOWN') AS league,
    d.bronze_season,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Team attributes
    d.name AS team_name,
    d.short_name,
    d.slug,
    d.name_code,
    d.gender,
    TRY_CAST(d.type AS INTEGER) AS team_type,
    d.national,
    d.disabled,
    TRY_CAST(d.ranking AS INTEGER) AS ranking,
    d.user_count,
    d.country_alpha2,
    d.country_alpha3,
    d.country_name,
    d.country_slug,
    d.category_id,
    d.category_name,
    d.category_slug,
    d.team_colors_primary,
    d.team_colors_secondary,
    d.team_colors_text,
    CASE
        WHEN d.parent_team_id >= -9223372036854775808.0e0 AND d.parent_team_id < 9223372036854775808.0e0 AND d.parent_team_id = FLOOR(d.parent_team_id)
            THEN TRY_CAST(d.parent_team_id AS BIGINT)
    END AS parent_team_id,
    d.parent_team_name,
    d.parent_team_slug,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
