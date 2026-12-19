-- silver.espn_match_teams — сторона матча (home/away): 28 статов Summary и метаданные deep
-- (#2704, эпик #2702). Схема-истина: configs/medallion/espn_silver/core_schema.yaml + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year).
-- Зерно: (competition_slug, season_year, event_id, team_id).
-- Ограждение (fencing): INNER JOIN к DISTINCT (competition_slug, season_year, event_id)
-- родительской таблицы iceberg.bronze.espn_match (0 сирот на стыке пачек, 0 fan-out).
-- Единая шкала процентов: 5 долей Bronze 0..1 (pass_pct, shot_pct, cross_pct, longball_pct,
-- tackle_pct) умножаются на 100.0 в шкалу 0..100 рядом с possession_pct; 22 счётчика -> INTEGER.
-- Pure SELECT: таблицу, партиции и _silver_created_at добавляет раннер.
WITH fenced_matches AS (
    SELECT DISTINCT
        competition_slug,
        season_year,
        event_id
    FROM iceberg.bronze.espn_match
    WHERE competition_slug IS NOT NULL
      AND season_year IS NOT NULL
      AND event_id IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            t.*,
            ROW_NUMBER() OVER (
                PARTITION BY t.competition_slug, t.season_year, t.event_id, t.team_id
                ORDER BY t._ingested_at DESC NULLS LAST,
                    t._source_fetched_at DESC NULLS LAST,
                    t._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_team_stats t
        INNER JOIN fenced_matches m
            ON m.competition_slug = t.competition_slug
           AND m.season_year = t.season_year
           AND m.event_id = t.event_id
        WHERE t.competition_slug IS NOT NULL
          AND t.season_year IS NOT NULL
          AND t.event_id IS NOT NULL
          AND t.team_id IS NOT NULL
    ) ranked
    WHERE rn = 1
)
SELECT
    -- Identity
    d.competition_slug,
    d.season_year,
    d.event_id,
    d.team_id,

    -- Pre-match
    d.team AS team_name,
    d.home_away AS side,
    COALESCE(d.home_away = 'home', FALSE) AS is_home,
    d.formation,

    -- Post-match (percentages 0..100)
    d.possession_pct,
    d.pass_pct * 100.0 AS pass_pct,
    d.shot_pct * 100.0 AS shot_pct,
    d.cross_pct * 100.0 AS cross_pct,
    d.longball_pct * 100.0 AS longball_pct,
    d.tackle_pct * 100.0 AS tackle_pct,

    -- Post-match (22 integer counters)
    CAST(ROUND(d.total_shots) AS INTEGER) AS total_shots,
    CAST(ROUND(d.shots_on_target) AS INTEGER) AS shots_on_target,
    CAST(ROUND(d.blocked_shots) AS INTEGER) AS blocked_shots,
    CAST(ROUND(d.penalty_kick_goals) AS INTEGER) AS penalty_kick_goals,
    CAST(ROUND(d.penalty_kick_shots) AS INTEGER) AS penalty_kick_shots,
    CAST(ROUND(d.total_passes) AS INTEGER) AS total_passes,
    CAST(ROUND(d.accurate_passes) AS INTEGER) AS accurate_passes,
    CAST(ROUND(d.total_crosses) AS INTEGER) AS total_crosses,
    CAST(ROUND(d.accurate_crosses) AS INTEGER) AS accurate_crosses,
    CAST(ROUND(d.total_long_balls) AS INTEGER) AS total_long_balls,
    CAST(ROUND(d.accurate_long_balls) AS INTEGER) AS accurate_long_balls,
    CAST(ROUND(d.total_tackles) AS INTEGER) AS total_tackles,
    CAST(ROUND(d.effective_tackles) AS INTEGER) AS effective_tackles,
    CAST(ROUND(d.interceptions) AS INTEGER) AS interceptions,
    CAST(ROUND(d.total_clearance) AS INTEGER) AS total_clearance,
    CAST(ROUND(d.effective_clearance) AS INTEGER) AS effective_clearance,
    CAST(ROUND(d.saves) AS INTEGER) AS saves,
    CAST(ROUND(d.won_corners) AS INTEGER) AS won_corners,
    CAST(ROUND(d.offsides) AS INTEGER) AS offsides,
    CAST(ROUND(d.fouls_committed) AS INTEGER) AS fouls_committed,
    CAST(ROUND(d.yellow_cards) AS INTEGER) AS yellow_cards,
    CAST(ROUND(d.red_cards) AS INTEGER) AS red_cards,

    -- Metadata
    d.team_stats_state,
    (d.deep_stats_json IS NOT NULL) AS has_deep_stats,
    json_extract_scalar(d.deep_stats_json, '$.parser_version') AS deep_parser_version,
    TRY_CAST(json_extract_scalar(d.deep_stats_json, '$.has_xg') AS BOOLEAN) AS deep_has_xg,
    json_extract_scalar(d.deep_stats_json, '$.players_state') AS deep_players_state,

    -- Raw JSON (deep envelope manifests & unused roster athletes)
    NULLIF(json_format(json_extract(d.deep_stats_json, '$.unused')), 'null')
        AS deep_unused_athlete_ids_json,
    NULLIF(json_format(json_extract(d.deep_stats_json, '$.manifest')), 'null')
        AS deep_manifest_json,
    NULLIF(json_format(json_extract(d.deep_stats_json, '$.roster_manifest')), 'null')
        AS deep_roster_manifest_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._source_fetched_at AS _bronze_fetched_at,
    d._ingested_at AS _bronze_ingested_at,
    d.parser_version AS _parser_version,
    d.raw_uri AS _raw_uri
FROM dedup d
