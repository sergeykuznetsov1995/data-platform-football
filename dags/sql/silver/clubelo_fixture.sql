-- silver.clubelo_fixture — анонсированный матч /Fixtures ClubElo (прогноз сайта)
-- (#2043, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: один анонсированный матч (rating_date, game_id); партиция rating_date
-- страницы /Fixtures заменяется целиком (один прогноз на дату захвата).
-- Источник: iceberg.bronze.clubelo_fixture; строки с NULL rating_date или game_id
-- отбрасываются (правило NULL для ключа). Дедуп: ROW_NUMBER по (rating_date, game_id),
-- последняя fetched_at DESC NULLS LAST, _ingested_at DESC, тай-брейки _batch_id DESC,
-- row_seq DESC. has_home_slug / has_away_slug = соответствующий slug IS NOT NULL.
-- Pure SELECT: таблицу и _silver_created_at создаёт раннер.
WITH src AS (
    SELECT
        rating_date, game_id, kickoff_utc, competition, so_far_unit, draw_pct,
        home_key, home_slug, home_tlc, home_name, home_country, home_rank,
        home_so_far, home_win_pct,
        home_stake, home_stake_chance,
        home_stake_if_win, home_stake_if_draw, home_stake_if_loss,
        away_key, away_slug, away_tlc, away_name, away_country, away_rank,
        away_so_far, away_win_pct,
        away_stake, away_stake_chance,
        away_stake_if_win, away_stake_if_draw, away_stake_if_loss,
        row_seq, page_created_at, fetched_at, model_version,
        _batch_id, _ingested_at, _source
    FROM iceberg.bronze.clubelo_fixture
    WHERE rating_date IS NOT NULL
      AND game_id IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY rating_date, game_id
                ORDER BY fetched_at DESC NULLS LAST,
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
    rating_date,
    game_id,

    -- Pre-match
    kickoff_utc,
    competition,
    so_far_unit,
    draw_pct,
    home_key,
    home_slug,
    home_tlc,
    home_name,
    home_country,
    home_rank,
    home_so_far,
    home_win_pct,
    home_stake,
    home_stake_chance,
    home_stake_if_win,
    home_stake_if_draw,
    home_stake_if_loss,
    (home_slug IS NOT NULL) AS has_home_slug,
    away_key,
    away_slug,
    away_tlc,
    away_name,
    away_country,
    away_rank,
    away_so_far,
    away_win_pct,
    away_stake,
    away_stake_chance,
    away_stake_if_win,
    away_stake_if_draw,
    away_stake_if_loss,
    (away_slug IS NOT NULL) AS has_away_slug,

    -- Metadata
    row_seq,
    page_created_at,
    fetched_at,
    model_version,

    -- Lineage
    _batch_id AS _bronze_batch_id,
    _ingested_at AS _bronze_ingested_at,
    _source AS _bronze_source
FROM dedup
