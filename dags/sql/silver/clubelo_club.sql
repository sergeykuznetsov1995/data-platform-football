-- silver.clubelo_club — один клуб ClubElo: последний снимок страницы /Ranking + сводка истории
-- (#2042, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: один клуб (club_key). Источники: iceberg.bronze.clubelo_rank_snapshot,
-- iceberg.bronze.clubelo_history_manifest; строки с NULL club_key или rating_date
-- отбрасываются (правило NULL для ключа).
-- Последний снимок: ROW_NUMBER по club_key, ORDER BY rating_date DESC, _ingested_at DESC,
-- тай-брейк _batch_id DESC. Сводка истории: first/last_rating_date и rating_days_count =
-- MIN / MAX / COUNT(DISTINCT rating_date) по club_key.
-- Manifest: LEFT JOIN последней status='done' строки по строгому регистрозависимому slug
-- (captured_rating_date DESC NULLS LAST, fetched_at DESC NULLS LAST, _ingested_at DESC,
-- _batch_id DESC). Pure SELECT: таблицу и _silver_created_at создаёт раннер.
WITH snapshot_src AS (
    SELECT
        rating_date, club_key, slug, name, country,
        level, level_group, level_section,
        is_provisional, model_version,
        _batch_id, _ingested_at, _source
    FROM iceberg.bronze.clubelo_rank_snapshot
    WHERE club_key IS NOT NULL
      AND rating_date IS NOT NULL
),
snapshot_latest AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY club_key
                ORDER BY rating_date DESC, _ingested_at DESC, _batch_id DESC
            ) AS rn
        FROM snapshot_src s
    )
    WHERE rn = 1
),
snapshot_stats AS (
    SELECT
        club_key,
        MIN(rating_date) AS first_rating_date,
        MAX(rating_date) AS last_rating_date,
        COUNT(DISTINCT rating_date) AS rating_days_count
    FROM snapshot_src
    GROUP BY club_key
),
manifest_done AS (
    SELECT slug, club_name
    FROM (
        SELECT
            slug, club_name,
            ROW_NUMBER() OVER (
                PARTITION BY slug
                ORDER BY captured_rating_date DESC NULLS LAST,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC
            ) AS rn
        FROM iceberg.bronze.clubelo_history_manifest
        WHERE status = 'done'
          AND slug IS NOT NULL
    ) m
    WHERE rn = 1
)
SELECT
    -- Identity
    l.club_key,

    -- Club attributes & history summary
    l.slug,
    l.name,
    m.club_name AS manifest_club_name,
    l.country,
    l.level,
    l.level_group,
    l.level_section,
    l.is_provisional,
    (m.slug IS NOT NULL) AS has_history,
    st.first_rating_date,
    st.last_rating_date,
    st.rating_days_count,
    l.model_version,

    -- Lineage
    l._batch_id AS _bronze_batch_id,
    l._ingested_at AS _bronze_ingested_at,
    l._source AS _bronze_source
FROM snapshot_latest l
INNER JOIN snapshot_stats st ON st.club_key = l.club_key
LEFT JOIN manifest_done m ON m.slug = l.slug
