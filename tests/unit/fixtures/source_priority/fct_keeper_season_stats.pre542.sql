-- =============================================================================
-- Gold: fct_keeper_season_stats
-- =============================================================================
--
-- Per-season cross-source stats для вратарей: FBref (+ WhoScored) через
-- silver.xref_player. Структурно идентично fct_player_season_stats, но
-- источник = silver.fbref_keeper_profile.
--
-- #1590: FotMob-ветка (старый FotMob Silver keeper-профиль) удалена. Колонки,
-- питавшиеся только FotMob (save_percentage_fotmob, saves_per_90,
-- psxg_minus_ga, accurate_*_per_90, fotmob_rating), остаются в схеме как
-- типизированный NULL — схема витрины не меняется (решение владельца 29.09).
--
-- Design contract: docs/design/gold-star-schema.md §5.3 (issue #428).
-- Grain: (player_id, league, season). PK: natural composite — non-NULL по
-- INNER FBref-spine. FK: player_id → dim_player, team_id → dim_team
-- (orphan-fallback 'fb_<slug>', §6.2). Partitioning: (league, season).
--
-- #428 renames vs v1: player_id_canonical → player_id; primary_team_name
-- дропнут (контекст через dim_team); save_pct_fbref → save_pct (FBref —
-- primary spine; FotMob-шкала не калибрована, остаётся отдельной колонкой);
-- goals_prevented → psxg_minus_ga (см. ниже). Audit-таблица сохраняет
-- player_id_canonical (вне scope #428).
-- Spine — FBref subset из xref_player.
--
-- Cross-source season type: см. headerный комментарий fct_player_season_stats.sql.
-- #404 unified all silver/xref season onto the slug form → JOINs are slug = slug.
--
-- ⚠️ save_pct / save_percentage: FBref `save_pct` хранится как % (e.g. 75.5),
--    FotMob `save_percentage` — также формат %, но шкала может различаться.
--    Чтобы не маскировать расхождения, обе колонки публикуются БЕЗ COALESCE
--    (#428: FBref-колонка теперь `save_pct` — дизайн-имя §5.3, FBref primary;
--    FotMob остаётся `save_percentage_fotmob`). После калибровки в R1 —
--    решить, можно ли свернуть в одну.
--
-- ⚠️ psxg_minus_ga (§5.3): FBref PSxG мёртв с Feb-2026 (keeper_adv в
--    expected-NULL allowlist) → колонка берётся из FotMob `goals_prevented`,
--    который и есть PSxG − GA (xGOT faced минус пропущенные).
--
-- HARD_FACT (5): matches, minutes, clean_sheets, yellow_cards, red_cards —
--                FBref only since #1590.
-- UNIQUE_FBREF (~13): goals_against, goals_against_per90, shots_on_target_against,
--                     saves, save_pct_fbref, wins, draws, losses, clean_sheet_pct,
--                     pk_faced, pk_allowed, pk_saved, pk_missed, pk_save_pct.
-- UNIQUE_FOTMOB (typed NULL since #1590): save_percentage_fotmob, saves_per_90, goals_prevented,
--                    accurate_passes_per_90, accurate_long_balls_per_90,
--                    fotmob_rating.
-- UNIQUE_WHOSCORED (3): keeper_saves_whoscored, keeper_pickups_whoscored,
--                       keeper_claims_whoscored — event-aggregate из SPADL,
--                       no overlap с FBref `saves` (другая дефиниция: SPADL
--                       keeper_save включает on-target shots где вратарь
--                       реально парировал, не учитывая блоки defender'ов).
--
-- Cross-source audit-diff (FBref - FotMob per HARD_FACT) вынесены в отдельную
-- таблицу `gold.fct_keeper_season_stats_audit`.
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

-- Team FK bridge (#428 §5.3): fb.squad (FBref squad NAME) → canonical team_id.
-- ⚠️ JOIN обязан включать (league, season) — feedback_xref_join_season_predicate.
xref_team_fbref AS (
    SELECT DISTINCT
        canonical_id,
        source_id                                         AS fbref_team_name,
        league,
        season
    FROM iceberg.silver.xref_team
    WHERE source = 'fbref'
      AND confidence <> 'orphan'
),

-- #463: silver.fbref_keeper_profile grain = (player_id, squad, league, season)
-- — зимний трансфер даёт 2 строки на вратаря-сезон. Gold PK остаётся
-- (player_id, league, season).
-- #515 (Вариант B): счётчики СУММИРУЮТСЯ по клубам сезона (SUM ... OVER w);
-- team_id — от клуба с максимумом минут (rn=1, §5.3; tie → squad ASC). Ratio с
-- известной формулой (save_pct / clean_sheet_pct / goals_against_per90 /
-- pk_save_pct) пересчитываются из суммированных счётчиков, но ТОЛЬКО для
-- мульти-squad строк (COUNT(*) OVER w > 1) — одноклубные вратари сохраняют
-- родной FBref-ratio (0-diff к Варианту A).
fb_dedup AS (
    SELECT * FROM (
        SELECT
            player_id,
            league,
            season,
            squad,
            SUM(mp)                      OVER w AS mp,
            SUM(minutes)                 OVER w AS minutes,
            SUM(clean_sheets)            OVER w AS clean_sheets,
            SUM(yellow_cards)            OVER w AS yellow_cards,
            SUM(red_cards)               OVER w AS red_cards,
            SUM(goals_against)           OVER w AS goals_against,
            SUM(shots_on_target_against) OVER w AS shots_on_target_against,
            SUM(saves)                   OVER w AS saves,
            SUM(wins)                    OVER w AS wins,
            SUM(draws)                   OVER w AS draws,
            SUM(losses)                  OVER w AS losses,
            SUM(pk_faced)                OVER w AS pk_faced,
            SUM(pk_allowed)              OVER w AS pk_allowed,
            SUM(pk_saved)                OVER w AS pk_saved,
            SUM(pk_missed)               OVER w AS pk_missed,
            -- ratio с известной формулой → пересчёт из сумм (#515 B2), но только
            -- для мульти-squad; одноклубные сохраняют родной FBref-ratio.
            CASE WHEN COUNT(*) OVER w > 1
                 THEN ROUND(CAST(SUM(goals_against) OVER w AS DOUBLE)
                            * 90.0 / NULLIF(SUM(minutes) OVER w, 0), 2)
                 ELSE goals_against_per90
            END                          AS goals_against_per90,
            CASE WHEN COUNT(*) OVER w > 1
                 THEN ROUND(CAST(SUM(saves) OVER w AS DOUBLE)
                            / NULLIF(SUM(shots_on_target_against) OVER w, 0) * 100, 1)
                 ELSE save_pct
            END                          AS save_pct,
            CASE WHEN COUNT(*) OVER w > 1
                 THEN ROUND(CAST(SUM(clean_sheets) OVER w AS DOUBLE)
                            / NULLIF(SUM(mp) OVER w, 0) * 100, 1)
                 ELSE clean_sheet_pct
            END                          AS clean_sheet_pct,
            CASE WHEN COUNT(*) OVER w > 1
                 THEN ROUND(CAST(SUM(pk_saved) OVER w AS DOUBLE)
                            / NULLIF(SUM(pk_faced) OVER w, 0) * 100, 1)
                 ELSE pk_save_pct
            END                          AS pk_save_pct,
            ROW_NUMBER() OVER (
                PARTITION BY player_id, league, season
                ORDER BY minutes DESC NULLS LAST, squad
            ) AS rn
        FROM iceberg.silver.fbref_keeper_profile
        WINDOW w AS (PARTITION BY player_id, league, season)
    ) WHERE rn = 1
)

SELECT
    -- ========= PK / FK (per-season) =========
    xf.canonical_id                                      AS player_id,
    xf.league                                            AS league,
    xf.season_year                                       AS season,
    COALESCE(
        xt.canonical_id,
        'fb_' || lower(regexp_replace(fb.squad, '[^a-zA-Z0-9]+', '_'))
    )                                                    AS team_id,

    -- ========= HARD_FACT (FBref; FotMob fallback removed in #1590) =========
    fb.mp                                                      AS matches,
    CAST(fb.minutes AS DOUBLE)                                 AS minutes,
    CAST(fb.clean_sheets AS DOUBLE)                            AS clean_sheets,
    CAST(fb.yellow_cards AS DOUBLE)                            AS yellow_cards,
    CAST(fb.red_cards AS DOUBLE)                               AS red_cards,

    -- ========= UNIQUE_FBREF (keeper-specific) =========
    fb.goals_against,
    fb.goals_against_per90,
    fb.shots_on_target_against,
    fb.saves,
    -- #428: дизайн-имя save_pct (FBref primary); FotMob-вариант остаётся
    -- отдельной колонкой save_percentage_fotmob (шкалы не калиброваны).
    fb.save_pct,
    fb.wins,
    fb.draws,
    fb.losses,
    fb.clean_sheet_pct,
    fb.pk_faced,
    fb.pk_allowed,
    fb.pk_saved,
    fb.pk_missed,
    fb.pk_save_pct,

    -- ========= UNIQUE_FOTMOB (keeper-specific) — typed NULL since #1590 =========
    CAST(NULL AS double)                                 AS save_percentage_fotmob,
    CAST(NULL AS double)                                 AS saves_per_90,
    -- #428 §5.3: был FotMob goals_prevented ≡ PSxG − GA (FBref PSxG мёртв Feb-2026).
    CAST(NULL AS double)                                 AS psxg_minus_ga,
    CAST(NULL AS double)                                 AS accurate_passes_per_90,
    CAST(NULL AS double)                                 AS accurate_long_balls_per_90,
    CAST(NULL AS double)                                 AS fotmob_rating,

    -- ========= UNIQUE_WHOSCORED (3) =========
    ws.keeper_saves                                      AS keeper_saves_whoscored,
    ws.keeper_pickups                                    AS keeper_pickups_whoscored,
    ws.keeper_claims                                     AS keeper_claims_whoscored,

    -- ========= Lineage =========
    CURRENT_TIMESTAMP                                    AS _gold_created_at

-- INNER JOIN на FBref keeper Silver: spine = FBref всех игроков, но keeper-витрина
-- должна содержать только тех, кто реально вратарь (silver.fbref_keeper_profile
-- уже отфильтрован WHERE pos LIKE '%GK%'). INNER JOIN автоматически даёт нужный
-- набор без отдельного WHERE pos-условия.
FROM xref_fbref xf
-- #463: fb_dedup (max-minutes club) вместо raw silver — keeper-профиль теперь
-- per-(player, squad); без дедупа PK развалится на мульти-squad вратарях.
INNER JOIN fb_dedup fb
    ON  fb.player_id = xf.fbref_player_id
    AND fb.league    = xf.league
    AND fb.season    = xf.season_year
LEFT JOIN xref_team_fbref xt
    ON  xt.fbref_team_name = fb.squad
    AND xt.league          = xf.league
    AND xt.season          = xf.season_year
-- WhoScored event-aggregate: keeper_saves/pickups/claims. JOIN на varchar slug.
LEFT JOIN iceberg.silver.whoscored_player_season_aggregate ws
    ON  ws.canonical_id = xf.canonical_id
    AND ws.league       = xf.league
    AND ws.season       = xf.season_slug
