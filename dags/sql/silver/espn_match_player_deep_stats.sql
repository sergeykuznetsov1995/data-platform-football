-- silver.espn_match_player_deep_stats — глубокие метрики сыгравших игроков ESPN Core в формате EAV
-- (#2705, эпик #2702). Схема-истина: configs/medallion/espn_silver/core_schema.yaml + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year) — 1-в-1 с Bronze.
-- Зерно: (competition_slug, season_year, event_id, team_id, athlete_id, stat_category, stat_name).
-- Ограждение (fencing): завершённая вторая стадия deep — дедуплицированный родительский матч
-- в iceberg.bronze.espn_match имеет deep_state = 'completed', оба дедуплицированных конверта
-- iceberg.bronze.espn_team_stats матча имеют $.players_state = 'completed', а актуальная строка
-- игрока в iceberg.bronze.espn_match_lineup имеет deep_stats_json IS NOT NULL.
-- Дедупликация родительской строки (competition_slug, season_year, event_id, team_id, athlete_id)
-- выполняется строго до CROSS JOIN UNNEST по $.statistics.splits.categories[*].stats[*]
-- (разреженный каталог 83–146+ метрик по #1513 с сохранением маски has_xg);
-- _parser_version = COALESCE($.parser_version, parser_version),
-- _raw_uri = COALESCE($.manifest.raw_uri, raw_uri).
-- Все окна, GROUP BY и JOIN строго локальны партиции (competition_slug, season_year).
-- Pure SELECT: таблицу, партиции и _silver_created_at добавляет раннер.
WITH fenced_matches AS (
    SELECT
        competition_slug,
        season_year,
        event_id
    FROM (
        SELECT
            m.competition_slug,
            m.season_year,
            m.event_id,
            m.deep_state,
            ROW_NUMBER() OVER (
                PARTITION BY m.competition_slug, m.season_year, m.event_id
                ORDER BY m._ingested_at DESC NULLS LAST,
                    m._source_fetched_at DESC NULLS LAST,
                    m._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_match m
        WHERE m.competition_slug IS NOT NULL
          AND m.season_year IS NOT NULL
          AND m.event_id IS NOT NULL
    ) ranked_matches
    WHERE rn = 1
      AND deep_state = 'completed'
),
dedup_team_stats AS (
    SELECT
        competition_slug,
        season_year,
        event_id,
        team_id,
        deep_stats_json
    FROM (
        SELECT
            t.competition_slug,
            t.season_year,
            t.event_id,
            t.team_id,
            t.deep_stats_json,
            ROW_NUMBER() OVER (
                PARTITION BY t.competition_slug, t.season_year, t.event_id, t.team_id
                ORDER BY t._ingested_at DESC NULLS LAST,
                    t._source_fetched_at DESC NULLS LAST,
                    t._batch_id DESC NULLS LAST
            ) AS rn
        FROM iceberg.bronze.espn_team_stats t
        WHERE t.competition_slug IS NOT NULL
          AND t.season_year IS NOT NULL
          AND t.event_id IS NOT NULL
          AND t.team_id IS NOT NULL
    ) ranked_teams
    WHERE rn = 1
),
fenced_stage2_matches AS (
    SELECT
        t.competition_slug,
        t.season_year,
        t.event_id
    FROM dedup_team_stats t
    INNER JOIN fenced_matches m
        ON m.competition_slug = t.competition_slug
       AND m.season_year = t.season_year
       AND m.event_id = t.event_id
    GROUP BY t.competition_slug, t.season_year, t.event_id
    HAVING COUNT(*) = 2
       AND COUNT(
           CASE
               WHEN json_extract_scalar(t.deep_stats_json, '$.players_state') = 'completed'
               THEN 1
           END
       ) = 2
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
        INNER JOIN fenced_stage2_matches m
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
      AND deep_stats_json IS NOT NULL
),
categories AS (
    SELECT
        d.*,
        NULLIF(TRIM(json_extract_scalar(c.category_j, '$.name')), '') AS stat_category,
        c.category_j
    FROM dedup d
    CROSS JOIN UNNEST(
        TRY_CAST(
            json_extract(d.deep_stats_json, '$.statistics.splits.categories')
            AS ARRAY(JSON)
        )
    ) AS c(category_j)
),
stats AS (
    SELECT
        c.*,
        NULLIF(TRIM(json_extract_scalar(s.stat_j, '$.name')), '') AS stat_name,
        json_extract_scalar(s.stat_j, '$.abbreviation') AS stat_abbreviation,
        TRY_CAST(json_extract_scalar(s.stat_j, '$.value') AS DOUBLE) AS stat_value,
        json_extract_scalar(s.stat_j, '$.displayValue') AS stat_display_value
    FROM categories c
    CROSS JOIN UNNEST(
        TRY_CAST(json_extract(c.category_j, '$.stats') AS ARRAY(JSON))
    ) AS s(stat_j)
)
SELECT
    -- Identity
    s.competition_slug,
    s.season_year,
    s.event_id,
    s.team_id,
    s.athlete_id,
    s.stat_category,
    s.stat_name,

    -- Pre-match
    s.home_away AS side,

    -- Post-match
    s.stat_abbreviation,
    s.stat_value,
    s.stat_display_value,

    -- Metadata
    TRY_CAST(json_extract_scalar(s.deep_stats_json, '$.has_xg') AS BOOLEAN) AS has_xg,

    -- Lineage
    s._batch_id AS _bronze_batch_id,
    s._source_fetched_at AS _bronze_fetched_at,
    s._ingested_at AS _bronze_ingested_at,
    COALESCE(
        NULLIF(TRIM(json_extract_scalar(s.deep_stats_json, '$.parser_version')), ''),
        s.parser_version
    ) AS _parser_version,
    COALESCE(
        NULLIF(TRIM(json_extract_scalar(s.deep_stats_json, '$.manifest.raw_uri')), ''),
        s.raw_uri
    ) AS _raw_uri
FROM stats s
WHERE s.stat_category IS NOT NULL
  AND s.stat_name IS NOT NULL
