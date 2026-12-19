-- silver.espn_matches — карточка матча в турнир-сезоне ESPN (#2704, эпик #2702).
-- Схема-истина: configs/medallion/espn_silver/core_schema.yaml (tables.espn_matches) + README.
-- Контекст и партиционирование (§8): (competition_slug, season_year) — 1-в-1 с Bronze.
-- Зерно: одна строка на (competition_slug, season_year, event_id), все строки Bronze 1-в-1
-- без бизнес-фильтрации (сыгранные, будущие SCHEDULED, отменённые, withdrawn/moved и
-- duplicate_of сохраняются с явными булевыми флагами; бизнес-фильтрация остаётся в Gold).
-- season_slug: из дат окна издания турнира (с партиционным подхватом от соседних матчей
-- той же партиции для ещё не скачанных SCHEDULED-строк), fallback на MIN/MAX(YEAR(kickoff))
-- по партиции (competition_slug, season_year), иначе LPAD(CAST(season_year AS VARCHAR), 4, '0').
-- Все окна строго локальны партиции (competition_slug, season_year) для predicate pushdown.
-- Pure SELECT: таблицу, партиции и _silver_created_at добавляет раннер.
WITH dedup AS (
    SELECT *
    FROM (
        SELECT
            m.*,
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
    ) ranked
    WHERE rn = 1
),
season_bounds AS (
    SELECT
        d.*,
        COALESCE(
            d.season_start_date,
            MIN(d.season_start_date) OVER (PARTITION BY d.competition_slug, d.season_year)
        ) AS eff_season_start_date,
        COALESCE(
            d.season_end_date,
            MAX(d.season_end_date) OVER (PARTITION BY d.competition_slug, d.season_year)
        ) AS eff_season_end_date,
        MIN(YEAR(d.kickoff)) OVER (PARTITION BY d.competition_slug, d.season_year) AS min_kickoff_year,
        MAX(YEAR(d.kickoff)) OVER (PARTITION BY d.competition_slug, d.season_year) AS max_kickoff_year
    FROM dedup d
)
SELECT
    -- Identity
    d.competition_slug,
    d.season_year,
    d.event_id,

    -- Pre-match
    CASE
        WHEN d.eff_season_start_date IS NOT NULL AND d.eff_season_end_date IS NOT NULL THEN
            CASE
                WHEN YEAR(d.eff_season_start_date) <> YEAR(d.eff_season_end_date) THEN
                    LPAD(CAST(MOD(YEAR(d.eff_season_start_date), 100) AS VARCHAR), 2, '0')
                    || LPAD(CAST(MOD(YEAR(d.eff_season_end_date), 100) AS VARCHAR), 2, '0')
                ELSE LPAD(CAST(YEAR(d.eff_season_start_date) AS VARCHAR), 4, '0')
            END
        WHEN d.min_kickoff_year IS NOT NULL
             AND d.max_kickoff_year IS NOT NULL
             AND d.min_kickoff_year <> d.max_kickoff_year THEN
            LPAD(CAST(MOD(d.min_kickoff_year, 100) AS VARCHAR), 2, '0')
            || LPAD(CAST(MOD(d.max_kickoff_year, 100) AS VARCHAR), 2, '0')
        ELSE LPAD(CAST(d.season_year AS VARCHAR), 4, '0')
    END AS season_slug,
    CAST(d.kickoff AS DATE) AS match_date,
    d.kickoff AS kickoff_utc,
    d.kickoff_confirmed,
    d.season_type_id,
    d.season_type_name,
    d.stage_slug,
    d.group_name,
    d.season_start_date,
    d.season_end_date,
    d.leg,
    d.home_team_id,
    d.home_team AS home_team_name,
    d.away_team_id,
    d.away_team AS away_team_name,
    d.home_formation,
    d.away_formation,
    d.venue_id,
    d.venue AS venue_name,
    d.referee AS referee_name,

    -- Post-match
    d.status,
    d.terminal,
    d.played_final,
    d.terminal_nonplayed,
    d.home_score,
    d.away_score,
    d.home_score_h1,
    d.away_score_h1,
    d.home_score_h2,
    d.away_score_h2,
    d.home_score_et,
    d.away_score_et,
    d.home_shootout,
    d.away_shootout,
    d.home_aggregate,
    d.away_aggregate,
    d.advance_team_id,
    d.attendance,

    -- Metadata
    d.status_map_version,
    d.disposition,
    d.reason,
    d.lineup_state,
    d.team_stats_state,
    d.events_state,
    d.deep_state,
    d.parse_state,
    d.duplicate_of,
    (d.duplicate_of IS NOT NULL) AS is_duplicate_edition,
    COALESCE(d.lineup_state = 'captured', FALSE) AS has_lineup,
    COALESCE(d.team_stats_state = 'captured', FALSE) AS has_team_stats,
    COALESCE(d.events_state = 'captured', FALSE) AS has_events,
    COALESCE(d.deep_state = 'completed', FALSE) AS has_deep_completed,
    d.first_fetched_at,
    d.rechecked_at,
    d.first_published_at,
    d.status_checked_at,

    -- Raw JSON
    d.officials_json,
    d.anomalies AS anomalies_json,

    -- Lineage
    d._batch_id AS _bronze_batch_id,
    d._source_fetched_at AS _bronze_fetched_at,
    d._ingested_at AS _bronze_ingested_at,
    d.parser_version AS _parser_version,
    d.raw_uri AS _raw_uri
FROM season_bounds d
