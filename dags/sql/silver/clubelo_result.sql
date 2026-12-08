-- silver.clubelo_result — матч страницы /Results ClubElo (без результата — строка-прогноз)
-- (#2043, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: один матч (match_date, home_key, away_key) страницы /Results.
-- Источник: iceberg.bronze.clubelo_result; строки с NULL match_date, home_key или
-- away_key отбрасываются (правило NULL для ключа). Дедуп: ROW_NUMBER по (match_date,
-- home_key, away_key), последняя rating_date DESC, fetched_at DESC NULLS LAST,
-- _ingested_at DESC, тай-брейки _batch_id DESC, row_seq DESC.
-- has_home_slug / has_away_slug = соответствующий slug IS NOT NULL.
-- Pure SELECT: таблицу и _silver_created_at создаёт раннер.
WITH src AS (
    SELECT
        match_date, home_key, away_key,
        home_slug, home_tlc, home_name, home_country, home_rank,
        away_slug, away_tlc, away_name, away_country, away_rank,
        prior_delta, prior_delta_sigma, prior_delta_raw, hfa, elo_pct,
        ft, et, pen,
        game_delta, game_delta_sigma,
        post_game_delta, post_game_delta_sigma,
        is_final,
        row_seq, rating_date, page_created_at, fetched_at, model_version,
        _batch_id, _ingested_at, _source
    FROM iceberg.bronze.clubelo_result
    WHERE match_date IS NOT NULL
      AND home_key IS NOT NULL
      AND away_key IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY match_date, home_key, away_key
                ORDER BY rating_date DESC,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC,
                    row_seq DESC
            ) AS rn
        FROM src s
    )
    WHERE rn = 1
)
SELECT
    -- Identity
    match_date,
    home_key,
    away_key,

    -- Pre-match
    home_slug,
    home_tlc,
    home_name,
    home_country,
    home_rank,
    (home_slug IS NOT NULL) AS has_home_slug,
    away_slug,
    away_tlc,
    away_name,
    away_country,
    away_rank,
    (away_slug IS NOT NULL) AS has_away_slug,
    prior_delta,
    prior_delta_sigma,
    prior_delta_raw,
    hfa,
    elo_pct,

    -- Post-match
    ft,
    et,
    pen,
    game_delta,
    game_delta_sigma,
    post_game_delta,
    post_game_delta_sigma,
    is_final,

    -- Metadata
    row_seq,
    rating_date,
    page_created_at,
    fetched_at,
    model_version,

    -- Lineage
    _batch_id AS _bronze_batch_id,
    _ingested_at AS _bronze_ingested_at,
    _source AS _bronze_source
FROM dedup
