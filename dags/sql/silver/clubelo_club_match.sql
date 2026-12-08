-- silver.clubelo_club_match — строка матчевой ленты клуба ClubElo (клубная страница)
-- (#2043, эпик #2040). Схема-истина: configs/medallion/clubelo_silver/core_schema.yaml + README.
-- Глобальная таблица: без турнира и сезона, без партиций.
-- Зерно: одна строка ленты клуба (slug, row_seq последнего захвата).
-- Источники: iceberg.bronze.clubelo_club_match, iceberg.bronze.clubelo_history_manifest;
-- строки с NULL slug или row_seq отбрасываются (правило NULL для ключа).
-- Fencing: INNER JOIN к manifest_latest — последнему status='done' батчу манифеста
-- на slug (captured_rating_date DESC NULLS LAST, fetched_at DESC NULLS LAST,
-- _ingested_at DESC, _batch_id DESC): позиции row_seq разных захватов никогда
-- не смешиваются. Дедуп защитный: ROW_NUMBER по (slug, row_seq) тем же порядком.
-- has_opp_slug = opp_slug IS NOT NULL. Pure SELECT: таблицу и _silver_created_at
-- создаёт раннер.
WITH manifest_latest AS (
    SELECT slug, _batch_id
    FROM (
        SELECT
            slug, _batch_id,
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
          AND _batch_id IS NOT NULL
    ) m
    WHERE rn = 1
),
src AS (
    SELECT
        c.slug, c.row_seq, c.match_date, c.venue,
        c.opp_slug, c.opp_tlc, c.opp_name, c.opp_country, c.opp_rank,
        c.prior_delta, c.prior_delta_sigma, c.hfa, c.elo_pct,
        c.ft, c.et, c.pen,
        c.game_delta, c.game_delta_sigma,
        c.post_game_delta, c.post_game_delta_sigma,
        c.elo_change, c.new_elo, c.new_rank, c.has_result,
        c.captured_rating_date, c.fetched_at, c.model_version,
        c._batch_id, c._ingested_at, c._source
    FROM iceberg.bronze.clubelo_club_match c
    INNER JOIN manifest_latest m
        ON m.slug = c.slug
       AND m._batch_id = c._batch_id
    WHERE c.slug IS NOT NULL
      AND c.row_seq IS NOT NULL
),
dedup AS (
    SELECT *
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (
                PARTITION BY slug, row_seq
                ORDER BY captured_rating_date DESC NULLS LAST,
                    fetched_at DESC NULLS LAST,
                    _ingested_at DESC,
                    _batch_id DESC
            ) AS rn
        FROM src s
    )
    WHERE rn = 1
)
SELECT
    -- Identity
    slug,
    row_seq,

    -- Pre-match
    match_date,
    venue,
    opp_slug,
    opp_tlc,
    opp_name,
    opp_country,
    opp_rank,
    (opp_slug IS NOT NULL) AS has_opp_slug,
    prior_delta,
    prior_delta_sigma,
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
    elo_change,
    new_elo,
    new_rank,
    has_result,

    -- Metadata
    captured_rating_date,
    fetched_at,
    model_version,

    -- Lineage
    _batch_id AS _bronze_batch_id,
    _ingested_at AS _bronze_ingested_at,
    _source AS _bronze_source
FROM dedup
