-- =============================================================================
-- Gold: fct_team_season_stats_audit
-- =============================================================================
--
-- DQ-audit таблица для cross-source согласованности по HARD_FACT метрикам в
-- `gold.fct_team_season_stats`. НЕ business-витрина: содержит ТОЛЬКО
-- технические diff-колонки + PK.
--
-- Convention: diff = FBref - <source> для каждого HARD_FACT (FBref — primary
-- spine на team-grain). Для MODELED xG diff'ы вычисляются между Understat и
-- SofaScore (Understat = primary per RX2; FBref не отдаёт xG на team-level).
--
-- Зерно: (team_id, league, season). INNER JOIN FBref ∩ Understat
-- (Understat = primary secondary с coverage 100% APL). WhoScored / SofaScore —
-- LEFT JOIN → diff = NULL когда источник отсутствует. FotMob diff (#97) —
-- типизированный NULL с #1590 (старый FotMob Silver удалён; схема не меняется).
--
-- Использование:
--   1. DQ coverage WARNING — ABS(diff) <= threshold у ≥95% rows.
--   2. Engineer-debug при «не сходятся goals/shots в дашборде».
--   3. R1 калибровка thresholds → docs/research/R1_cross_source_thresholds.md.
--
-- Audit-таблица читает Silver заново (НЕ gold.fct_team_season_stats):
--   one-hop правило (project_gold_cleanup_2026-05-12).
--
-- #478: производный gold-этаж удалён — per-source season rollups (бывшие
-- gold.*_team_season, #370) инлайнены ниже как УСЕЧЁННЫЕ CTE (только колонки,
-- нужные diff'ам; выражения дословно из main-файла).
--
-- KNOWN GAP (#705, намеренно): main-факт публикует penalties_won/penalties_conceded
-- (WhoScored fallback, #161), но здесь они НЕ аудируются — нет ws_penalties CTE и
-- penalties_*_diff колонок. Это осознанный пропуск, не упущение:
--   (а) FBref убрал PKwon/PKcon с сезона 2025/26 → у diff'а нет FBref-baseline
--       (audit-конвенция = FBref − <source>); для текущего сезона он был бы вакуумным;
--   (б) audit спроектирован дешёвым (Silver-only) и намеренно НЕ сканирует
--       silver.whoscored_events_spadl (его читает ws_penalties в main-файле).
-- ⚠️ Синхронизировать вручную с fct_team_season_stats.sql.
--
-- #556: остаётся inline .sql (НЕ мигрирован на source_priority.yaml) — per-source
-- diff-layout несовместим с single-COALESCE эмиттером. Sync усечённых CTE выше
-- закреплён тестом TestAuditCteSync. Решение: docs/decisions/season-audit-inline.md
-- =============================================================================

WITH
xref_fbref AS (
    SELECT DISTINCT
        canonical_id,
        source_id                                         AS fbref_team_name,
        league,
        -- #404: silver.xref_team.season is slug now → season_year & season_slug
        -- are both the same slug ('2425'); the legacy year-start build is gone.
        season                                            AS season_year,
        season                                            AS season_slug
    FROM iceberg.silver.xref_team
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

xref_ws AS (
    SELECT
        source_id                                         AS ws_team_name,
        league,
        season                                            AS season_slug,
        MIN(canonical_id)                                 AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'whoscored'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

xref_ss AS (
    SELECT
        source_id                                         AS ss_team_name,
        league,
        season                                            AS season_slug,
        MIN(canonical_id)                                 AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'sofascore'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

-- WhoScored numeric↔name mapping (see main fct file header for KNOWN GAP).
ws_name_to_id AS (
    SELECT DISTINCT CAST(CAST(home_team_id AS BIGINT) AS varchar) AS ws_team_id,
                    home_team                                     AS ws_team_name,
                    league, season
    FROM iceberg.bronze.whoscored_schedule_current
    WHERE home_team_id IS NOT NULL
    UNION
    SELECT DISTINCT CAST(CAST(away_team_id AS BIGINT) AS varchar) AS ws_team_id,
                    away_team                                     AS ws_team_name,
                    league, season
    FROM iceberg.bronze.whoscored_schedule_current
    WHERE away_team_id IS NOT NULL
),

ws_canonical_id AS (
    SELECT
        xw.canonical_id,
        wn.league,
        wn.season                                         AS season_slug,
        MAX(wn.ws_team_id)                                AS ws_team_id
    FROM ws_name_to_id wn
    INNER JOIN xref_ws xw
        ON  xw.ws_team_name = wn.ws_team_name
        AND xw.league       = wn.league
        AND xw.season_slug  = wn.season
    GROUP BY xw.canonical_id, wn.league, wn.season
),

-- ===== Inlined per-source season aggregates (#478, усечены до diff-колонок) =====

us_team_season AS (
    SELECT
        team_id_canonical,
        CAST(COUNT(*) AS INTEGER)           AS games_played,
        CAST(SUM(goals)         AS INTEGER) AS goals,
        CAST(SUM(goals_against) AS INTEGER) AS goals_against,
        SUM(xg)                             AS xg,
        SUM(xg_against)                     AS xg_against,
        league,
        season
    FROM iceberg.silver.understat_team_match
    GROUP BY team_id_canonical, league, season
),

ws_season_rollup AS (
    SELECT
        team_id,
        COUNT(*)                   AS matches_seen,
        SUM(shots_total)           AS shots_total,
        SUM(shots_on_target_proxy) AS shots_on_target_proxy,
        SUM(interceptions)         AS interceptions,
        SUM(tackle_won)            AS tackle_won,
        SUM(fouls_committed)       AS fouls_committed,
        league,
        season
    FROM iceberg.silver.whoscored_team_match
    GROUP BY team_id, league, season
),

ss_team_season AS (
    SELECT
        xs.canonical_id                            AS canonical_id,
        stm.league                                 AS league,
        stm.season                                 AS season,
        CAST(COUNT(*)                  AS INTEGER) AS appearances,
        CAST(SUM(stm.goals_for)        AS INTEGER) AS goals,
        CAST(SUM(stm.goals_against)    AS INTEGER) AS goals_conceded,
        CAST(SUM(stm.assists)          AS INTEGER) AS assists,
        CAST(SUM(stm.yellow_cards)     AS INTEGER) AS yellow_cards,
        CAST(SUM(stm.red_cards)        AS INTEGER) AS red_cards,
        CAST(SUM(stm.total_shots)      AS INTEGER) AS total_shots,
        CAST(SUM(stm.shots_on_target)  AS INTEGER) AS shots_on_target,
        CAST(SUM(stm.interceptions)    AS INTEGER) AS interceptions,
        CAST(SUM(stm.tackles_won)      AS INTEGER) AS tackles_won,
        CAST(SUM(stm.fouls)            AS INTEGER) AS fouls_committed,
        CAST(SUM(stm.offsides)         AS INTEGER) AS offsides,
        CAST(SUM(stm.total_crosses)    AS INTEGER) AS total_crosses,
        ROUND(SUM(stm.expected_goals),         2)  AS expected_goals,
        ROUND(SUM(stm.expected_goals_against), 2)  AS expected_goals_against
    FROM iceberg.silver.sofascore_team_match stm
    INNER JOIN xref_ss xs
        ON  xs.ss_team_name = stm.team_id
        AND xs.league       = stm.league
        AND xs.season_slug  = stm.season
    WHERE stm.team_id IS NOT NULL
    GROUP BY xs.canonical_id, stm.league, stm.season
)

SELECT
    -- ========= PK (грейн совпадает с fct_team_season_stats) =========
    xf.canonical_id                                      AS team_id,
    xf.league                                            AS league,
    xf.season_year                                       AS season,

    -- ========= Understat diff (INNER JOIN — всегда non-NULL) =========
    (CAST(fb.mp                AS DOUBLE) - CAST(us.games_played AS DOUBLE)) AS matches_diff_understat,
    (CAST(fb.goals             AS DOUBLE) - CAST(us.goals         AS DOUBLE)) AS goals_diff_understat,
    (CAST(fb.gk_goals_against  AS DOUBLE) - CAST(us.goals_against AS DOUBLE)) AS goals_against_diff_understat,
    -- Understat не агрегирует shots в season-grain → no shots_diff_understat.

    -- ========= WhoScored diff (LEFT JOIN → NULL when absent) =========
    (CAST(fb.mp              AS DOUBLE) - CAST(ws.matches_seen        AS DOUBLE)) AS matches_diff_whoscored,
    (CAST(fb.total_shots     AS DOUBLE) - CAST(ws.shots_total         AS DOUBLE)) AS shots_diff_whoscored,
    (CAST(fb.shots_on_target AS DOUBLE) - CAST(ws.shots_on_target_proxy AS DOUBLE)) AS shots_on_target_diff_whoscored,
    (CAST(fb.interceptions   AS DOUBLE) - CAST(ws.interceptions       AS DOUBLE)) AS interceptions_diff_whoscored,
    (CAST(fb.tackles_won     AS DOUBLE) - CAST(ws.tackle_won          AS DOUBLE)) AS tackles_won_diff_whoscored,
    (CAST(fb.fouls_committed AS DOUBLE) - CAST(ws.fouls_committed     AS DOUBLE)) AS fouls_committed_diff_whoscored,

    -- ========= SofaScore diff (LEFT JOIN → NULL when absent) =========
    (CAST(fb.mp                AS DOUBLE) - CAST(ss.appearances       AS DOUBLE)) AS matches_diff_sofascore,
    (CAST(fb.goals             AS DOUBLE) - CAST(ss.goals             AS DOUBLE)) AS goals_diff_sofascore,
    (CAST(fb.gk_goals_against  AS DOUBLE) - CAST(ss.goals_conceded    AS DOUBLE)) AS goals_against_diff_sofascore,
    (CAST(fb.assists           AS DOUBLE) - CAST(ss.assists           AS DOUBLE)) AS assists_diff_sofascore,
    (CAST(fb.yellow_cards      AS DOUBLE) - CAST(ss.yellow_cards      AS DOUBLE)) AS yellow_cards_diff_sofascore,
    (CAST(fb.red_cards         AS DOUBLE) - CAST(ss.red_cards         AS DOUBLE)) AS red_cards_diff_sofascore,
    (CAST(fb.total_shots       AS DOUBLE) - CAST(ss.total_shots       AS DOUBLE)) AS shots_diff_sofascore,
    (CAST(fb.shots_on_target   AS DOUBLE) - CAST(ss.shots_on_target   AS DOUBLE)) AS shots_on_target_diff_sofascore,
    (CAST(fb.interceptions     AS DOUBLE) - CAST(ss.interceptions     AS DOUBLE)) AS interceptions_diff_sofascore,
    (CAST(fb.tackles_won       AS DOUBLE) - CAST(ss.tackles_won       AS DOUBLE)) AS tackles_won_diff_sofascore,
    (CAST(fb.fouls_committed   AS DOUBLE) - CAST(ss.fouls_committed   AS DOUBLE)) AS fouls_committed_diff_sofascore,
    (CAST(fb.offsides          AS DOUBLE) - CAST(ss.offsides          AS DOUBLE)) AS offsides_diff_sofascore,
    (CAST(fb.crosses           AS DOUBLE) - CAST(ss.total_crosses     AS DOUBLE)) AS crosses_diff_sofascore,

    -- ========= MODELED xG diff (different models, expected to disagree) =========
    -- FBref не отдаёт team-level xG → primary = Understat, secondary = SofaScore.
    ROUND(CAST(us.xg         AS DOUBLE) - CAST(ss.expected_goals         AS DOUBLE), 4) AS xg_diff_us_vs_ss,
    ROUND(CAST(us.xg_against AS DOUBLE) - CAST(ss.expected_goals_against AS DOUBLE), 4) AS xg_against_diff_us_vs_ss,

    -- ========= FotMob diff (#97) — typed NULL since #1590 =========
    CAST(NULL AS DOUBLE)                                 AS matches_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS goals_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS goals_against_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS shots_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS shots_on_target_diff_fotmob,
    CAST(NULL AS DOUBLE)                                 AS xg_diff_us_vs_fm,

    -- ========= Lineage =========
    CURRENT_TIMESTAMP                                     AS _gold_created_at

FROM xref_fbref xf
INNER JOIN iceberg.silver.fbref_team_season_profile fb
    ON  fb.team    = xf.fbref_team_name
    AND fb.league  = xf.league
    AND fb.season  = xf.season_year
INNER JOIN us_team_season us
    ON  us.team_id_canonical = xf.canonical_id
    AND us.league            = xf.league
    AND us.season            = xf.season_slug
LEFT JOIN ws_canonical_id wci
    ON  wci.canonical_id = xf.canonical_id
    AND wci.league       = xf.league
    AND wci.season_slug  = xf.season_slug
LEFT JOIN ws_season_rollup ws
    ON  ws.team_id = wci.ws_team_id
    AND ws.league  = wci.league
    AND ws.season  = wci.season_slug
LEFT JOIN ss_team_season ss
    ON  ss.canonical_id = xf.canonical_id
    AND ss.league       = xf.league
    AND ss.season       = xf.season_slug
