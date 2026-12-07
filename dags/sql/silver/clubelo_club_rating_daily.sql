-- silver.clubelo_club_rating_daily — рейтинг клуба ClubElo на дату, снимок страницы /Ranking
-- (#2042, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: один клуб (club_key: slug как есть или ~CC:Name у клуба без ссылки) в один rating_date.
-- Источник: iceberg.bronze.clubelo_rank_snapshot; строки с NULL rating_date или club_key
-- отбрасываются (правило NULL для ключа). Дедуп: ROW_NUMBER по (rating_date, club_key),
-- последняя _ingested_at DESC, тай-брейк _batch_id DESC.
-- Пробелы rating_date в Bronze не заполняются форвардом. elo_delta_1d = TRY_CAST(
-- elo_delta_1d_raw AS DOUBLE), сырой текст сайта хранится рядом (elo_delta_1d_raw).
-- Pure SELECT: таблицу и _silver_created_at создаёт раннер.
WITH src AS (
    SELECT
        rating_date, club_key, slug, name, country,
        level, level_group, level_section,
        rank, elo, elo_precise, golo, elo_delta_1d_raw,
        is_provisional, page_created_at, fetched_at, model_version,
        _batch_id, _ingested_at, _source
    FROM iceberg.bronze.clubelo_rank_snapshot
    WHERE rating_date IS NOT NULL
      AND club_key IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY rating_date, club_key
                ORDER BY _ingested_at DESC, _batch_id DESC
            ) AS rn
        FROM src s
    )
    WHERE rn = 1
)
SELECT
    -- Identity
    rating_date,
    club_key,

    -- Attributes & ratings
    slug,
    name,
    country,
    level,
    level_group,
    level_section,
    rank,
    elo,
    elo_precise,
    golo,
    TRY_CAST(elo_delta_1d_raw AS DOUBLE) AS elo_delta_1d,
    elo_delta_1d_raw,
    is_provisional,
    page_created_at,
    fetched_at,
    model_version,

    -- Lineage
    _batch_id AS _bronze_batch_id,
    _ingested_at AS _bronze_ingested_at,
    _source AS _bronze_source
FROM dedup
