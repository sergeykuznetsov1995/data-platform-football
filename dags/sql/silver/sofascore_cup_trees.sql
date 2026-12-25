-- silver.sofascore_cup_trees — один узел турнирной сетки плей-офф (cup tree node) в сезоне (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_cup_trees).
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
        NULLIF(TRIM(cup_tree_id), '') AS resolved_cup_tree_id,
        NULLIF(TRIM(node_id), '') AS resolved_node_id,
        COALESCE(
            CASE
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}$') THEN TRIM(season)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{2}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 1, 2) || SUBSTR(TRIM(season), 4, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{2}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 6, 2)
                WHEN REGEXP_LIKE(TRIM(season), '^\d{4}[/\-–]\d{4}$') THEN SUBSTR(TRIM(season), 3, 2) || SUBSTR(TRIM(season), 8, 2)
            END,
            TRIM(season)
        ) AS resolved_season_slug
    FROM iceberg.bronze.sofascore_cup_trees
    WHERE season IS NOT NULL
      AND TRIM(season) <> ''
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.resolved_source_tournament_id, s.resolved_source_season_id, s.resolved_cup_tree_id, s.resolved_node_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_source_tournament_id IS NOT NULL
          AND s.resolved_source_season_id IS NOT NULL
          AND s.resolved_cup_tree_id IS NOT NULL
          AND s.resolved_node_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_cup_tree_id AS cup_tree_id,
    d.resolved_node_id AS node_id,

    -- Context
    COALESCE(d.raw_league, 'SS-' || d.resolved_source_tournament_id, 'UNKNOWN') AS league,
    d.bronze_season,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Tree & Round attributes
    NULLIF(TRIM(d.parent_node_id), '') AS parent_node_id,
    d.block_kind,
    d.block_id,
    d.id AS source_id,
    NULLIF(TRIM(d.round_id), '') AS round_id,
    TRY_CAST(d.round_order AS INTEGER) AS round_order,
    d.round_description,
    TRY_CAST(d.round_type AS INTEGER) AS round_type,
    TRY_CAST(d.matches_in_round AS INTEGER) AS matches_in_round,
    TRY_CAST(d."order" AS INTEGER) AS node_order,
    d.finished,
    d.event_in_progress,
    d.has_next_round_link,
    d.automatic_progression,
    d.result,
    d.home_team_score,
    d.away_team_score,
    d.series_start_date_timestamp,

    -- Venue attributes
    CASE
        WHEN d.venue_id >= -9223372036854775808.0e0 AND d.venue_id < 9223372036854775808.0e0 AND d.venue_id = FLOOR(d.venue_id)
            THEN TRY_CAST(d.venue_id AS BIGINT)
    END AS venue_id,
    d.venue_name,
    d.venue_slug,
    d.venue_stadium_name,
    d.venue_city_name,
    d.venue_city_state,
    COALESCE(
        CASE
            WHEN d.venue_stadium_capacity >= -9223372036854775808.0e0 AND d.venue_stadium_capacity < 9223372036854775808.0e0 AND d.venue_stadium_capacity = FLOOR(d.venue_stadium_capacity)
                THEN TRY_CAST(d.venue_stadium_capacity AS BIGINT)
        END,
        CASE
            WHEN d.venue_capacity >= -9223372036854775808.0e0 AND d.venue_capacity < 9223372036854775808.0e0 AND d.venue_capacity = FLOOR(d.venue_capacity)
                THEN TRY_CAST(d.venue_capacity AS BIGINT)
        END
    ) AS venue_capacity,
    d.venue_venue_coordinates_latitude AS venue_latitude,
    d.venue_venue_coordinates_longitude AS venue_longitude,
    d.venue_stadium_type,
    d.venue_hidden,

    -- Raw JSON
    d.children_json,
    d.participants_json,
    d.events_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
