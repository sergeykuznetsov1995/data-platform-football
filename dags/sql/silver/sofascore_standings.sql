-- silver.sofascore_standings — строка турнирной таблицы (standings/total) команды в группе и сезоне (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_standings).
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
        COALESCE(NULLIF(TRIM("group"), ''), '__total__') AS resolved_standing_group,
        COALESCE(NULLIF(TRIM(team_id), ''), NULLIF(TRIM(team), '')) AS resolved_team_key,
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}$') THEN TRIM(season)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{2}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 1, 2) || SUBSTR(TRIM(season), 4, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 6, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{4}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 8, 2)
            END,
            TRIM(season)
        ) AS resolved_season_slug
    FROM iceberg.bronze.sofascore_league_table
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
                PARTITION BY s.resolved_league, s.bronze_season, s.resolved_standing_group, s.resolved_team_key
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_league IS NOT NULL
          AND s.bronze_season IS NOT NULL
          AND s.resolved_standing_group IS NOT NULL
          AND s.resolved_team_key IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_league AS league,
    d.bronze_season,
    d.resolved_standing_group AS standing_group,
    d.resolved_team_key AS team_key,

    -- Context
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Attributes & Standings
    CASE
        WHEN REGEXP_LIKE(TRIM(d.team_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(d.team_id) AS BIGINT)
    END AS team_id,
    d.team_id AS team_id_raw,
    d.team AS team_name,
    TRY_CAST(d.position AS INTEGER) AS position,
    TRY_CAST(d.mp AS INTEGER) AS matches_played,
    TRY_CAST(d.w AS INTEGER) AS wins,
    TRY_CAST(d.d AS INTEGER) AS draws,
    TRY_CAST(d.l AS INTEGER) AS losses,
    TRY_CAST(d.gf AS INTEGER) AS goals_for,
    TRY_CAST(d.ga AS INTEGER) AS goals_against,
    TRY_CAST(d.gd AS INTEGER) AS goal_diff,
    TRY_CAST(d.pts AS INTEGER) AS points,
    d.promotion,

    -- Raw JSON
    d.promotion_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
