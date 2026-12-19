-- silver.espn_match_lineups — игрок в заявке команды на матч: минуты замен и 15 статов Summary
-- (#2704, эпик #2702). Схема-истина: configs/medallion/espn_silver/core_schema.yaml + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year).
-- Зерно: (competition_slug, season_year, event_id, team_id, athlete_id).
-- Ограждение (fencing): INNER JOIN к DISTINCT (competition_slug, season_year, event_id)
-- родительской таблицы iceberg.bronze.espn_match.
-- jersey / formation_place приводятся через TRY_CAST с сохранением *_raw; минуты замен
-- разбираются из clock.displayValue в substitutions_json (объекты $.subbedIn / $.subbedOut
-- или заменные элементы $.plays[*] с substitution = true, где сохранено "90'+3'" вместо
-- свёрнутого '93' в sub_in/sub_out) с fallback на sub_in/sub_out (исключая 'start'/'end').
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
            l.*,
            ROW_NUMBER() OVER (
                PARTITION BY l.competition_slug, l.season_year, l.event_id, l.team_id, l.athlete_id
                ORDER BY l._ingested_at DESC NULLS LAST,
                    l._source_fetched_at DESC NULLS LAST,
                    l._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_match_lineup l
        INNER JOIN fenced_matches m
            ON m.competition_slug = l.competition_slug
           AND m.season_year = l.season_year
           AND m.event_id = l.event_id
        WHERE l.competition_slug IS NOT NULL
          AND l.season_year IS NOT NULL
          AND l.event_id IS NOT NULL
          AND l.team_id IS NOT NULL
          AND l.athlete_id IS NOT NULL
    ) ranked
    WHERE rn = 1
),
sub_arrays AS (
    SELECT
        d.*,
        CASE
            WHEN json_extract_scalar(d.substitutions_json, '$.subbedIn.didSub') = 'true' THEN
                NULLIF(TRIM(json_extract_scalar(d.substitutions_json, '$.subbedIn.clock.displayValue')), '')
        END AS obj_in_clock,
        CASE
            WHEN json_extract_scalar(d.substitutions_json, '$.subbedOut.didSub') = 'true' THEN
                NULLIF(TRIM(json_extract_scalar(d.substitutions_json, '$.subbedOut.clock.displayValue')), '')
        END AS obj_out_clock,
        filter(
            TRY_CAST(json_extract(d.substitutions_json, '$.plays') AS ARRAY(JSON)),
            e -> json_extract_scalar(e, '$.substitution') = 'true'
                 AND NULLIF(TRIM(json_extract_scalar(e, '$.clock.displayValue')), '') IS NOT NULL
        ) AS sub_plays,
        CASE
            WHEN LOWER(TRIM(d.sub_in)) NOT IN ('start', 'end') THEN NULLIF(TRIM(d.sub_in), '')
        END AS fallback_in_clock,
        CASE
            WHEN LOWER(TRIM(d.sub_out)) NOT IN ('start', 'end') THEN NULLIF(TRIM(d.sub_out), '')
        END AS fallback_out_clock
    FROM dedup d
),
sub_clocks AS (
    SELECT
        s.*,
        CASE
            WHEN s.starter = TRUE THEN NULL
            WHEN s.obj_in_clock IS NOT NULL THEN s.obj_in_clock
            WHEN s.subbed_in = TRUE
                 AND json_extract_scalar(element_at(s.sub_plays, 1), '$.clock.displayValue') IS NOT NULL THEN
                TRIM(json_extract_scalar(element_at(s.sub_plays, 1), '$.clock.displayValue'))
            ELSE s.fallback_in_clock
        END AS effective_in_clock,
        CASE
            WHEN s.obj_out_clock IS NOT NULL THEN s.obj_out_clock
            WHEN s.subbed_out = TRUE THEN COALESCE(
                CASE
                    WHEN s.subbed_in = TRUE
                         AND json_extract_scalar(element_at(s.sub_plays, 2), '$.clock.displayValue') IS NOT NULL THEN
                        TRIM(json_extract_scalar(element_at(s.sub_plays, 2), '$.clock.displayValue'))
                    ELSE TRIM(json_extract_scalar(element_at(s.sub_plays, 1), '$.clock.displayValue'))
                END,
                s.fallback_out_clock
            )
            ELSE s.fallback_out_clock
        END AS effective_out_clock
    FROM sub_arrays s
)
SELECT
    -- Identity
    c.competition_slug,
    c.season_year,
    c.event_id,
    c.team_id,
    c.athlete_id,

    -- Pre-match
    c.team AS team_name,
    c.home_away AS side,
    COALESCE(c.home_away = 'home', FALSE) AS is_home,
    c.player AS player_name,
    TRY_CAST(TRIM(c.jersey) AS INTEGER) AS jersey_number,
    c.jersey AS jersey_raw,
    c.position,
    TRY_CAST(TRIM(c.formation_place) AS INTEGER) AS formation_place,
    c.formation_place AS formation_place_raw,
    c.starter,

    -- Post-match (substitutions)
    c.subbed_in,
    c.subbed_out,
    TRY_CAST(NULLIF(regexp_extract(TRIM(c.effective_in_clock), '^(\d+)', 1), '') AS INTEGER)
        AS sub_in_minute,
    TRY_CAST(NULLIF(regexp_extract(TRIM(c.effective_in_clock), '\+(\d+)', 1), '') AS INTEGER)
        AS sub_in_added_minute,
    c.sub_in AS sub_in_raw,
    TRY_CAST(NULLIF(regexp_extract(TRIM(c.effective_out_clock), '^(\d+)', 1), '') AS INTEGER)
        AS sub_out_minute,
    TRY_CAST(NULLIF(regexp_extract(TRIM(c.effective_out_clock), '\+(\d+)', 1), '') AS INTEGER)
        AS sub_out_added_minute,
    c.sub_out AS sub_out_raw,
    c.replaced_athlete_id,

    -- Post-match (15 integer Summary stats)
    CAST(ROUND(c.appearances) AS INTEGER) AS appearances,
    CAST(ROUND(c.sub_ins) AS INTEGER) AS sub_ins,
    CAST(ROUND(c.total_goals) AS INTEGER) AS total_goals,
    CAST(ROUND(c.goal_assists) AS INTEGER) AS goal_assists,
    CAST(ROUND(c.own_goals) AS INTEGER) AS own_goals,
    CAST(ROUND(c.total_shots) AS INTEGER) AS total_shots,
    CAST(ROUND(c.shots_on_target) AS INTEGER) AS shots_on_target,
    CAST(ROUND(c.fouls_committed) AS INTEGER) AS fouls_committed,
    CAST(ROUND(c.fouls_suffered) AS INTEGER) AS fouls_suffered,
    CAST(ROUND(c.offsides) AS INTEGER) AS offsides,
    CAST(ROUND(c.yellow_cards) AS INTEGER) AS yellow_cards,
    CAST(ROUND(c.red_cards) AS INTEGER) AS red_cards,
    CAST(ROUND(c.saves) AS INTEGER) AS saves,
    CAST(ROUND(c.shots_faced) AS INTEGER) AS shots_faced,
    CAST(ROUND(c.goals_conceded) AS INTEGER) AS goals_conceded,

    -- Metadata
    COALESCE(c.lineup_anomaly, FALSE) AS lineup_anomaly,
    (c.deep_stats_json IS NOT NULL) AS has_deep_stats,

    -- Raw JSON
    c.substitutions_json,

    -- Lineage
    c._batch_id AS _bronze_batch_id,
    c._source_fetched_at AS _bronze_fetched_at,
    c._ingested_at AS _bronze_ingested_at,
    c.parser_version AS _parser_version,
    c.raw_uri AS _raw_uri
FROM sub_clocks c
