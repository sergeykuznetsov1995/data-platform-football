-- silver.sofascore_player_season_stats — сезонная статистика игрока SofaScore (type='overall') (#2829, эпик #2826).
-- Схема-истина: configs/medallion/sofascore_silver/core_schema.yaml (tables.sofascore_player_season_stats).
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
            CASE
                WHEN unique_tournament_id > 0 THEN CAST(unique_tournament_id AS VARCHAR)
            END,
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
        COALESCE(
            NULLIF(TRIM(source_season_id), ''),
            CASE
                WHEN sofascore_season_id > 0 THEN CAST(sofascore_season_id AS VARCHAR)
            END
        ) AS resolved_source_season_id,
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
    FROM iceberg.bronze.sofascore_player_season_stats
    WHERE season IS NOT NULL
      AND TRIM(season) <> ''
      AND COALESCE(NULLIF(LOWER(TRIM("type")), ''), 'overall') = 'overall'
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY s.resolved_source_tournament_id, s.resolved_source_season_id, s.resolved_player_id
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.id DESC NULLS LAST,
                    s.raw_content_hash DESC NULLS LAST
            ) AS rn
        FROM staged s
        WHERE s.resolved_source_tournament_id IS NOT NULL
          AND s.resolved_source_season_id IS NOT NULL
          AND s.resolved_player_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.resolved_source_tournament_id AS source_tournament_id,
    d.resolved_source_season_id AS source_season_id,
    d.resolved_player_id AS player_id,

    -- Context
    COALESCE(d.raw_league, 'SS-' || d.resolved_source_tournament_id, 'UNKNOWN') AS league,
    d.bronze_season,
    d.resolved_season_slug AS season_slug,
    CASE
        WHEN d.raw_source_tournament_id IS NOT NULL AND d.raw_source_season_id IS NOT NULL THEN 'source'
        WHEN d.resolved_source_tournament_id IS NOT NULL THEN 'recovered'
        ELSE 'legacy_label'
    END AS context_origin,

    -- Team & Metadata
    d.team_id,
    d.team_name,
    NULLIF(LOWER(TRIM(d."type")), '') AS stats_type,
    d.statistics_type,
    d.id AS source_record_id,

    -- Metrics (alphabetical per core_schema.yaml)
    d.accurate_chipped_passes,
    d.accurate_crosses,
    d.accurate_crosses_percentage,
    d.accurate_final_third_passes,
    d.accurate_long_balls,
    d.accurate_long_balls_percentage,
    d.accurate_opposition_half_passes,
    d.accurate_own_half_passes,
    d.accurate_passes,
    d.accurate_passes_percentage,
    d.aerial_duels_won,
    d.aerial_duels_won_percentage,
    d.aerial_lost,
    d.appearances,
    d.assists,
    d.attempt_penalty_miss,
    d.attempt_penalty_post,
    d.attempt_penalty_target,
    d.average_top_speed,
    d.ball_recovery,
    d.big_chances_created,
    d.big_chances_missed,
    d.blocked_shots,
    d.clean_sheet,
    d.clearances,
    d.corners_taken,
    d.count_rating,
    d.crosses_not_claimed,
    d.defensive_contributions,
    d.direct_red_cards,
    d.dispossessed,
    d.dribbled_past,
    d.duel_lost,
    d.error_lead_to_goal,
    d.error_lead_to_shot,
    d.expected_assists,
    COALESCE(d.expected_goal_involvements, d.expected_goals_involvement) AS expected_goal_involvements,
    d.expected_goals,
    d.expected_goals_conceded,
    d.expected_goals_on_target,
    d.expected_goals_on_target_conceded,
    d.fouls,
    d.free_kick_goal,
    d.goal_conversion_percentage,
    d.goal_involvements,
    d.goal_kicks,
    d.goals,
    d.goals_assists_sum,
    d.goals_conceded,
    d.goals_conceded_inside_the_box,
    d.goals_conceded_outside_the_box,
    d.goals_from_inside_the_box,
    d.goals_from_outside_the_box,
    d.goals_prevented,
    d.ground_duels_won,
    d.ground_duels_won_percentage,
    d.headed_goals,
    d.high_claims,
    d.high_speed_running_percentage,
    d.hit_woodwork,
    d.inaccurate_passes,
    d.interceptions,
    d.key_passes,
    d.kilometers_covered,
    d.kilometers_covered_per90,
    d.left_foot_goals,
    d.matches_started,
    d.meters_covered,
    d.meters_covered_high_speed_running,
    d.meters_covered_high_speed_running_per90,
    COALESCE(d.meters_covered_jogging, TRY_CAST(d.meters_covered_jogging_legacy_bigint AS DOUBLE)) AS meters_covered_jogging,
    d.meters_covered_running,
    d.meters_covered_running_per90,
    d.meters_covered_sprinting,
    d.meters_covered_sprinting_per90,
    COALESCE(d.meters_covered_walking, TRY_CAST(d.meters_covered_walking_legacy_bigint AS DOUBLE)) AS meters_covered_walking,
    COALESCE(d.meters_covered_walking_jogging, TRY_CAST(d.meters_covered_walking_jogging_legacy_bigint AS DOUBLE)) AS meters_covered_walking_jogging,
    d.minutes_played,
    d.number_of_sprints,
    d.number_of_sprints_per90,
    d.offsides,
    d.outfielder_blocks,
    d.own_goals,
    d.pass_to_assist,
    d.penalties_taken,
    d.penalty_conceded,
    COALESCE(d.penalty_conversion, TRY_CAST(d.penalty_conversion_legacy_bigint AS DOUBLE)) AS penalty_conversion,
    d.penalty_faced,
    d.penalty_goals,
    d.penalty_save,
    COALESCE(d.penalty_save_percentage, TRY_CAST(d.penalty_save_percentage_legacy_bigint AS DOUBLE)) AS penalty_save_percentage,
    d.penalty_won,
    d.possession_lost,
    d.possession_won_att_third,
    d.punches,
    d.rating,
    d.red_cards,
    d.right_foot_goals,
    d.running_percentage,
    d.runs_out,
    d.saved_shots_from_inside_the_box,
    d.saved_shots_from_outside_the_box,
    d.saves,
    d.saves_caught,
    d.saves_parried,
    d.saves_percentage,
    d.scoring_frequency,
    COALESCE(d.set_piece_conversion, TRY_CAST(d.set_piece_conversion_legacy_bigint AS DOUBLE)) AS set_piece_conversion,
    d.shot_from_set_piece,
    d.shots_from_inside_the_box,
    d.shots_from_outside_the_box,
    d.shots_off_target,
    d.shots_on_target,
    d.sprinting_percentage,
    d.substitutions_in,
    d.substitutions_out,
    d.successful_dribbles,
    d.successful_dribbles_percentage,
    d.successful_runs_out,
    d.tackles,
    d.tackles_won,
    d.tackles_won_percentage,
    d.top_speed,
    d.total_attempt_assist,
    d.total_chipped_passes,
    d.total_contest,
    d.total_cross,
    d.total_duels_won,
    d.total_duels_won_percentage,
    d.total_long_balls,
    d.total_opposition_half_passes,
    d.total_own_half_passes,
    d.total_passes,
    d.total_rating,
    d.total_shots,
    d.totw_appearances,
    d.touches,
    d.touches_in_opp_box,
    d.unsuccessful_touches,
    COALESCE(d.walking_jogging_percentage, TRY_CAST(d.walking_jogging_percentage_legacy_bigint AS DOUBLE)) AS walking_jogging_percentage,
    d.was_fouled,
    d.yellow_cards,
    d.yellow_red_cards,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._ingested_at AS _bronze_ingested_at,
    d.raw_content_hash AS _raw_content_hash,
    d.raw_blob_key AS _raw_blob_key
FROM dedup d
