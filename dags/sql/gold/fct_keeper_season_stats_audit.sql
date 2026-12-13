-- =============================================================================
-- Gold: fct_keeper_season_stats_audit
-- =============================================================================
--
-- DQ-audit таблица для cross-source согласованности по HARD_FACT метрикам в
-- `gold.fct_keeper_season_stats`. Структурно идентично
-- fct_player_season_stats_audit, источник = silver.fbref_keeper_profile.
--
-- Audit columns:
--   * FotMob diff (3): matches/minutes/clean_sheets — typed NULL since #1590
--     (FotMob-сравнение удалено вместе со старым FotMob Silver; колонки
--     остаются — схема не меняется).
--   * WhoScored diff (1): saves_diff_whoscored — LEFT JOIN.
-- yellow/red skipped — у вратарей почти всегда 0/0, audit-сигнала нет.
--
-- Зерно: (player_id, league, season). Spine = FBref keepers (до #1590 —
-- INNER JOIN FBref∩FotMob).
--
-- #556: остаётся inline .sql (НЕ мигрирован на source_priority.yaml) — per-source
-- diff-layout несовместим с single-COALESCE эмиттером. Решение:
-- docs/decisions/season-audit-inline.md
-- =============================================================================

WITH
xref_fbref AS (
    SELECT DISTINCT
        canonical_id,
        source_id                                         AS fbref_player_id,
        league,
        season                                            AS season_slug,  -- varchar '2526' (для WS JOIN)
        season  /* #404: slug passthrough (was slug→year-start) */      AS season_year
    FROM iceberg.silver.xref_player
    WHERE source = 'fbref'
      AND confidence <> 'orphan'
      AND league IN (SELECT league FROM iceberg.gold.dim_competition)
      AND season IN (SELECT season FROM iceberg.gold.dim_season)
      AND league IN (
          'ENG-Premier League', 'ESP-La Liga', 'GER-Bundesliga',
          'ITA-Serie A', 'FRA-Ligue 1', 'INT-World Cup'
      )
      AND (
          (
              league = 'INT-World Cup'
              AND LENGTH(season) = 4
              AND SUBSTR(season, 1, 2) IN ('19', '20')
              AND TRY_CAST(SUBSTR(season, 3, 2) AS INTEGER)
                  <> MOD(TRY_CAST(SUBSTR(season, 1, 2) AS INTEGER) + 1, 100)
          )
          OR (
              league <> 'INT-World Cup'
              AND LENGTH(season) = 4
              AND TRY_CAST(SUBSTR(season, 3, 2) AS INTEGER)
                  = MOD(TRY_CAST(SUBSTR(season, 1, 2) AS INTEGER) + 1, 100)
          )
      )
),

-- #463/#515: silver keeper-профиль per-(player, squad) — счётчики СУММИРУЮТСЯ
-- по клубам сезона (SUM ... OVER w), зеркально fct_keeper_season_stats
-- (Вариант B). Иначе FBref-spine брал бы один клуб, а main fct — сумму → diff'ы
-- поехали бы.
fb_dedup AS (
    SELECT * FROM (
        SELECT
            player_id,
            league,
            season,
            SUM(mp)           OVER w AS mp,
            SUM(minutes)      OVER w AS minutes,
            SUM(clean_sheets) OVER w AS clean_sheets,
            SUM(saves)        OVER w AS saves,
            ROW_NUMBER() OVER (
                PARTITION BY player_id, league, season
                ORDER BY minutes DESC NULLS LAST, squad
            ) AS rn
        FROM iceberg.silver.fbref_keeper_profile
        WINDOW w AS (PARTITION BY player_id, league, season)
    ) WHERE rn = 1
)

SELECT
    -- ========= PK =========
    xf.canonical_id                                      AS player_id,
    xf.league                                            AS league,
    xf.season_year                                       AS season,

    -- ========= Audit (3 HARD_FACT diff vs FotMob) — typed NULL since #1590 =========
    CAST(NULL AS DOUBLE)                                 AS matches_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS minutes_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS clean_sheets_diff_fotmob,

    -- ========= WhoScored diff (1; LEFT JOIN) =========
    (CAST(fb.saves        AS DOUBLE) - CAST(ws.keeper_saves   AS DOUBLE)) AS saves_diff_whoscored,

    -- ========= Lineage =========
    CURRENT_TIMESTAMP                                    AS _gold_created_at

FROM xref_fbref xf
-- #463: fb_dedup (max-minutes club) вместо raw silver.
INNER JOIN fb_dedup fb
    ON  fb.player_id = xf.fbref_player_id
    AND fb.league    = xf.league
    AND fb.season    = xf.season_year
-- WhoScored event-aggregate: LEFT JOIN сохраняет FBref spine
-- (keeper_saves может быть NULL если вратарь не имеет WS coverage).
LEFT JOIN iceberg.silver.whoscored_player_season_aggregate ws
    ON  ws.canonical_id = xf.canonical_id
    AND ws.league       = xf.league
    AND ws.season       = xf.season_slug
