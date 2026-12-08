-- silver.clubelo_club_elo_history — точка рейтинга клуба ClubElo (кривая vega)
-- (#2043, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: одна точка рейтинга клуба (point_date кривой vega).
-- Источники: iceberg.bronze.clubelo_club_elo_point, iceberg.bronze.clubelo_history_manifest;
-- строки с NULL slug или point_date отбрасываются (правило NULL для ключа).
-- Fencing: INNER JOIN к manifest_done — DISTINCT (slug, _batch_id) по status='done';
-- разрешены все done-батчи на slug, DISTINCT не даёт фан-аута. Дедуп: ROW_NUMBER
-- по (slug, point_date), повторный захват берётся по последнему captured_rating_date
-- DESC NULLS LAST, fetched_at DESC NULLS LAST, _ingested_at DESC, тай-брейки
-- _batch_id DESC, point_seq DESC. Pure SELECT: таблицу и _silver_created_at создаёт раннер.
WITH manifest_done AS (
    SELECT DISTINCT slug, _batch_id
    FROM iceberg.bronze.clubelo_history_manifest
    WHERE status = 'done'
      AND slug IS NOT NULL
      AND _batch_id IS NOT NULL
),
src AS (
    SELECT
        p.slug, p.point_date, p.point_seq,
        p.elo, p.golo, p.segment_id,
        p.captured_rating_date, p.fetched_at, p.model_version,
        p._batch_id, p._ingested_at, p._source
    FROM iceberg.bronze.clubelo_club_elo_point p
    INNER JOIN manifest_done m
        ON m.slug = p.slug
       AND m._batch_id = p._batch_id
    WHERE p.slug IS NOT NULL
      AND p.point_date IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY slug, point_date
                ORDER BY captured_rating_date DESC NULLS LAST,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC,
                    point_seq DESC
            ) AS rn
        FROM src s
    )
    WHERE rn = 1
)
SELECT
    -- Identity
    slug,
    point_date,

    -- Rating curve & capture metadata
    point_seq,
    elo,
    golo,
    segment_id,
    captured_rating_date,
    fetched_at,
    model_version,

    -- Lineage
    _batch_id AS _bronze_batch_id,
    _ingested_at AS _bronze_ingested_at,
    _source AS _bronze_source
FROM dedup
