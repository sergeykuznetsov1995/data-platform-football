-- =============================================================================
-- Gold: fct_team_season_stats
-- =============================================================================
--
-- Per-season cross-source team stats: FBref + Understat + WhoScored + SofaScore
-- объединены через silver.xref_team. #1590: FotMob-ветка (старый FotMob Silver)
-- удалена; FotMob-only колонки (expected_assists, xgot, big_chances*,
-- shots_*_box) остаются типизированным NULL — схема витрины не меняется. Mirror of `fct_player_season_stats`
-- на team-уровне. Design contract: docs/decisions/T6_team_facts_schema.md §5.
--
--   * HARD_FACT counters (single column через COALESCE fb→us→ws→ss). FBref —
--     primary spine. Cross-source diff'ы → `fct_team_season_stats_audit`.
--   * MODELED xG / NPxG — Understat primary (RX2: coverage 99.2% vs SS 84.6%;
--     r ≥ 0.989). COALESCE fallback us → ss.
--   * MODELED xA (expected_assists) — был FotMob only (#97); team-grain xA не
--     отдают ни Understat, ни SofaScore на season-grain → NULL с #1590.
--   * UNIQUE_<source> — single column без суффикса (метрика отсутствует у
--     остальных источников).
--
-- Design contract: docs/design/gold-star-schema.md §5.4 (issue #428).
-- Grain: (team_id, league, season). Spine — FBref subset из xref_team.
-- PK = natural composite (все компоненты NOT NULL по INNER FBref spine;
-- xxhash64 + ROW_NUMBER tiebreaker не нужен — design doc §7).
-- Partitioning: (league, season) — passed by run_gold_transform().
--
-- #428 renames vs v1: team_id_canonical → team_id (plain FK id, паттерн
-- #438); primary_team_name дропнут — контекст через dim_team. Audit-таблица
-- сохраняет team_id_canonical (вне scope #428).
--
-- #478: производный gold-этаж удалён — per-source season rollups (бывшие
-- gold.{understat,whoscored,sofascore}_team_season, #370) инлайнены
-- ниже как CTE и читают Silver напрямую. ⚠️ Усечённые копии тех же CTE живут
-- в fct_team_season_stats_audit.sql — синхронизировать вручную.
--
-- Cross-source season type (all varchar slug 'YYNN' after #404):
--   * silver.xref_team.season                 = varchar slug '2526' (all sources)
--   * silver.fbref_team_season_profile.season = varchar slug '2526'
--   * silver.{understat,whoscored,sofascore}_team_match.season
--                                             = varchar slug '2526'
--     (season rollups над ними — инлайн-CTE ниже, #478)
--
--   #404 unified every silver/xref/gold season onto the slug form, so all
--   bridge JOINs are direct slug = slug (no varchar↔bigint / LPAD conversion).
--
-- xref source_id matching (verified vs xref_team.sql.j2):
--   * fbref source_id     = bronze.fbref_schedule.home/away (squad NAME).
--     fbref_team_season_profile хранит и `team` (squad name) и `team_id`
--     (lookup ID) — JOIN через `fb.team` для совпадения с xref source_id.
--   * understat            = team_id_canonical уже resolve'нут в Silver
--     (`us_team_season` CTE агрегирует silver.understat_team_match, который
--     keyed by canonical), LEFT JOIN напрямую по canonical_id (без xref CTE).
--   * whoscored source_id  = bronze.whoscored_schedule.home/away_team (NAME).
--     ws_team_season.team_id наследуется от team_id_raw из
--     events_spadl (NUMERIC после CAST(CAST(... AS BIGINT) AS varchar) — см.
--     feedback_bronze_double_id_cast.md). numeric↔name мост строит CTE
--     `ws_name_to_id` ниже поверх bronze.whoscored_schedule.home/away_team_id,
--     забэкфиленного на все сезоны из events (#126/#128) → bridge даёт match
--     (closed #120). WhoScored events существуют только для сезонов 2425/2526,
--     поэтому WS-колонки заполнены для season 2024/2025 (20/20); за старые
--     сезоны NULL из-за отсутствия source-данных, не из-за bridge.
--   * sofascore source_id  = bronze.sofascore_schedule.home/away_team.
--     ss_team_season.team_id = CAST(schedule.home_team AS varchar).
--
-- xref JOIN MUST include (league, season) predicate (feedback_xref_join_season_predicate.md):
--   silver.xref_team имеет per-(source, source_id, season) rows;
--   без season-condition будет fan-out 1.5-4×.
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

-- WhoScored numeric team_id ↔ team name mapping derived from bronze schedule.
-- schedule забэкфилен на все сезоны (incl. 2526=380, #128) → JOIN даёт match и
-- WS-колонки заполнены для текущего сезона (обоснование #161 penalties fallback).
ws_name_to_id AS (
    SELECT DISTINCT
        CAST(CAST(home_team_id AS BIGINT) AS varchar) AS ws_team_id,
        home_team                                     AS ws_team_name,
        league,
        season
    FROM iceberg.bronze.whoscored_schedule_current
    WHERE home_team_id IS NOT NULL
    UNION
    SELECT DISTINCT
        CAST(CAST(away_team_id AS BIGINT) AS varchar) AS ws_team_id,
        away_team                                     AS ws_team_name,
        league,
        season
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

-- ===== Team-finance sources (issue #192) =====
-- Capology has no schedule universe and therefore still bridges through
-- xref_team. Transfermarkt is already canonicalised by its state-selected
-- team-season reader below.
xref_cap AS (
    SELECT
        source_id                                         AS cap_club_name,
        league,
        season                                            AS season_slug,
        MIN(canonical_id)                                 AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'capology'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

-- State-selected Transfermarkt value. Legacy reproduces the historical
-- snapshot SUM; native v2 uses end-of-season assignment + as-of valuation.
tm_finance AS (
    SELECT
        team_id,
        league,
        season                                            AS season_slug,
        squad_market_value_eur
    FROM iceberg.gold.transfermarkt_team_season_market_value
),

-- Wage bill: forward-resolved through xref_cap BEFORE aggregating to canonical_id
-- so multiple Capology club spellings in one season sum into one row without
-- dropping wages or fanning out.
cap_finance AS (
    SELECT
        xcap.canonical_id,
        cps.league,
        cps.season                                        AS season_slug,
        CAST(SUM(cps.annual_gross_gbp) AS BIGINT)         AS total_wage_bill_gbp,
        CAST(SUM(cps.annual_gross_eur) AS BIGINT)         AS total_wage_bill_eur
    FROM iceberg.silver.capology_player_salaries cps
    INNER JOIN xref_cap xcap
        ON  xcap.cap_club_name = cps.club_name
        AND xcap.league        = cps.league
        AND xcap.season_slug   = cps.season
    WHERE cps.annual_gross_gbp IS NOT NULL
    GROUP BY xcap.canonical_id, cps.league, cps.season
),

-- Declared club payroll (#643): прямой team-level фонд (gross/net/adjusted) из
-- silver.capology_team_payrolls — богаче salary-sum cap_finance. canonical_id уже
-- разрешён в Silver (xref_team) → мост xref_cap не нужен.
cap_payroll AS (
    SELECT
        canonical_id,
        league,
        season                                            AS season_slug,
        total_gross_gbp                                   AS declared_payroll_gross_gbp,
        total_gross_eur                                   AS declared_payroll_gross_eur,
        total_net_gbp                                     AS declared_payroll_net_gbp,
        total_net_eur                                     AS declared_payroll_net_eur,
        adjusted_total_gross_gbp                          AS declared_payroll_adjusted_gross_gbp,
        adjusted_total_gross_eur                          AS declared_payroll_adjusted_gross_eur
    FROM iceberg.silver.capology_team_payrolls
    WHERE canonical_id IS NOT NULL
),

-- Трансферный баланс окна (#643): нетто-спенд (income/expense/balance) + squad-
-- метрики (size/age/foreign) из silver.capology_transfer_window — новые сигналы,
-- не выводимые из зарплат. canonical_id уже разрешён в Silver.
cap_transfer AS (
    SELECT
        canonical_id,
        league,
        season                                            AS season_slug,
        income_gbp                                        AS transfer_income_gbp,
        income_eur                                        AS transfer_income_eur,
        expense_gbp                                       AS transfer_expense_gbp,
        expense_eur                                       AS transfer_expense_eur,
        balance_gbp                                       AS transfer_balance_gbp,
        balance_eur                                       AS transfer_balance_eur,
        players                                           AS squad_size,
        age                                               AS avg_squad_age,
        "foreign"                                         AS foreign_count
    FROM iceberg.silver.capology_transfer_window
    WHERE canonical_id IS NOT NULL
),

-- =============================================================================
-- Inlined per-source season aggregates (#478) — бывшие gold.*_team_season (#370).
-- Производный gold-этаж удалён; rollups читают Silver напрямую.
-- ⚠️ Усечённые копии этих CTE живут в fct_team_season_stats_audit.sql —
-- синхронизировать вручную.
-- =============================================================================

-- ex gold.understat_team_season: rollup silver.understat_team_match (match-grain,
-- уже keyed by team_id_canonical — без xref). PPDA/OPPDA — simple mean across
-- matches: soccerdata не отдаёт числители/знаменатели на season-grain.
us_team_season AS (
    SELECT
        team_id_canonical,

        -- ========= HARD_FACT counters (SUM / COUNT) =========
        CAST(COUNT(*) AS INTEGER)                       AS games_played,
        CAST(SUM(CASE WHEN points = 3 THEN 1 ELSE 0 END) AS INTEGER) AS wins,
        CAST(SUM(CASE WHEN points = 1 THEN 1 ELSE 0 END) AS INTEGER) AS draws,
        CAST(SUM(CASE WHEN points = 0 THEN 1 ELSE 0 END) AS INTEGER) AS losses,
        CAST(SUM(goals)         AS INTEGER)             AS goals,
        CAST(SUM(goals_against) AS INTEGER)             AS goals_against,
        CAST(SUM(points)        AS INTEGER)             AS points,

        -- ========= MODELED xG (Understat primary per RX2) =========
        SUM(xg)                                         AS xg,
        SUM(xg_against)                                 AS xg_against,
        SUM(npxg)                                       AS npxg,
        SUM(npxg_against)                               AS npxg_against,
        SUM(xpts)                                       AS xpts,

        -- ========= Pressing / depth =========
        AVG(ppda)                                       AS ppda,
        AVG(oppda)                                      AS oppda,
        CAST(SUM(deep_completions)         AS INTEGER)  AS deep_completions,
        CAST(SUM(deep_completions_allowed) AS INTEGER)  AS deep_completions_allowed,

        league,
        season
    FROM iceberg.silver.understat_team_match
    GROUP BY team_id_canonical, league, season
),

-- ex gold.whoscored_team_season: rollup silver.whoscored_team_match. Pct/share
-- recomputed at season grain from SUM(ok)/SUM(total), NOT averaged across
-- matches (5 passes 100% + 500 passes 90% → true season pct ≈ 90.1%, не 95%).
ws_season_rollup AS (
    SELECT
        team_id,

        -- ========= Volume =========
        COUNT(*)                                                                  AS matches_seen,
        SUM(total_events)                                                          AS total_events,

        -- ========= Pass-block (SUM + recompute pct) =========
        SUM(pass_total)                                                            AS pass_total,
        SUM(pass_ok)                                                               AS pass_ok,
        ROUND(100.0 * SUM(pass_ok) / NULLIF(SUM(pass_total), 0), 2)                AS pass_pct,
        SUM(key_passes_ws)                                                         AS key_passes_ws,

        -- ========= Take-on (SUM + recompute) =========
        SUM(takeon_att)                                                            AS takeon_att,
        SUM(takeon_won)                                                            AS takeon_won,
        ROUND(100.0 * SUM(takeon_won) / NULLIF(SUM(takeon_att), 0), 2)             AS takeon_pct,

        -- ========= Defensive (SUM) =========
        SUM(tackle_att)                                                            AS tackle_att,
        SUM(tackle_won)                                                            AS tackle_won,
        SUM(interceptions)                                                         AS interceptions,
        SUM(clearances)                                                            AS clearances,
        SUM(ball_recoveries)                                                       AS ball_recoveries,

        -- ========= Shooting (SUM) =========
        SUM(shots_total)                                                           AS shots_total,
        SUM(shots_on_target_proxy)                                                 AS shots_on_target_proxy,

        -- ========= Discipline (SUM) =========
        SUM(fouls_committed)                                                       AS fouls_committed,

        -- ========= Spatial (SUM) =========
        SUM(touches_in_box)                                                        AS touches_in_box,
        SUM(defensive_actions_third)                                               AS defensive_actions_third,

        -- ========= Set-piece (recompute share at season grain) =========
        ROUND(100.0 * SUM(set_piece_events) / NULLIF(SUM(total_events), 0), 2)     AS set_piece_share_pct,

        league,
        season
    FROM iceberg.silver.whoscored_team_match
    GROUP BY team_id, league, season
),

-- Penalties from silver.whoscored_events_spadl AUDIT columns (#161: FBref убрал
-- PKwon/PKcon с сезона 2025/26 → WhoScored fallback; #736: one-hop через silver,
-- НЕ bronze). NB: считаем по `_action_source_note` (исходный WhoScored type) +
-- `qualifiers_raw` (сырой JSON), а НЕ по `action_canonical` — SPADL-канонизация
-- разбрасывает пенальти (Goal→'unknown'/shot, Save→'keeper_save', Foul→'foul'),
-- теряя ~80% сигнала, но audit-колонки silver сохраняют оригинал. Маркер пенальти
-- в qualifiers_raw — вложенный `{"type": {"value": 9, "displayName": "Penalty"}}`.
-- won = penalty-удар бьющей команды; conceded = _action_source_note='PenaltyFaced'
-- командой вратаря (оба счётчика сходятся 1:1 на APL 25/26). team_id_raw уже
-- double-cast в silver (feedback_bronze_double_id_cast.md).
ws_penalties AS (
    SELECT
        team_id_raw                                                              AS team_id,
        league,
        season,
        COUNT_IF(_action_source_note IN ('Goal', 'SavedShot', 'MissedShots', 'ShotOnPost')
                 AND regexp_like(COALESCE(qualifiers_raw, ''),
                                 '"displayName"\s*:\s*"Penalty"'))                 AS penalties_won,
        COUNT_IF(_action_source_note = 'PenaltyFaced')                            AS penalties_conceded
    FROM iceberg.silver.whoscored_events_spadl
    WHERE team_id_raw IS NOT NULL
    GROUP BY team_id_raw, league, season
),

ws_team_season AS (
    SELECT
        r.*,
        -- COALESCE → 0: команда с events, но без пенальти, должна давать 0 (не NULL).
        COALESCE(p.penalties_won, 0)                                              AS penalties_won,
        COALESCE(p.penalties_conceded, 0)                                         AS penalties_conceded
    FROM ws_season_rollup r
    LEFT JOIN ws_penalties p
        ON  p.team_id = r.team_id
        AND p.league  = r.league
        AND p.season  = r.season
),

-- ex gold.sofascore_team_season: rollup silver.sofascore_team_match (уже мерджит
-- match_stats PIVOT + schedule outcome + player_match_aggregate). Coverage gaps
-- (NULL on purpose): expected_assists / was_fouled / penalty_won / penalty_conceded
-- нет в bronze.sofascore_match_stats — финальный SELECT COALESCE'ит их из
-- FBref / Understat / WhoScored.
ss_match_rollup AS (
    SELECT
        xs.canonical_id           AS canonical_id,
        stm.league                AS league,
        stm.season                AS season,

        -- ===== Identity / appearances =====
        COUNT(*)                  AS appearances,
        SUM(stm.minutes)          AS minutes_played,

        -- ===== HARD_FACT — outcome =====
        SUM(stm.goals_for)        AS goals,
        SUM(stm.goals_against)    AS goals_conceded,
        SUM(stm.assists)          AS assists,

        -- ===== HARD_FACT — discipline =====
        SUM(stm.yellow_cards)     AS yellow_cards,
        SUM(stm.red_cards)        AS red_cards,
        SUM(stm.fouls)            AS fouls_committed,
        SUM(stm.offsides)         AS offsides,

        -- ===== HARD_FACT — shots =====
        SUM(stm.total_shots)      AS total_shots,
        SUM(stm.shots_on_target)  AS shots_on_target,

        -- ===== HARD_FACT — defending =====
        SUM(stm.interceptions)    AS interceptions,
        SUM(stm.tackles_won)      AS tackles_won,
        SUM(stm.total_tackles)    AS total_tackles,

        -- ===== HARD_FACT — passing =====
        SUM(stm.total_passes)     AS total_passes,
        SUM(stm.accurate_passes)  AS accurate_passes,

        -- ===== Possession =====
        AVG(stm.possession_pct)   AS possession_pct_avg,

        -- ===== MODELED =====
        SUM(stm.expected_goals)         AS expected_goals,
        SUM(stm.expected_goals_against) AS expected_goals_against,

        -- ===== UNIQUE_SOFASCORE — corners =====
        SUM(stm.corner_kicks)     AS corner_kicks,

        -- ===== UNIQUE_SOFASCORE — duels (totals for pct derivation) =====
        SUM(stm.ground_duels_won)   AS ground_duels_won,
        SUM(stm.ground_duels_total) AS ground_duels_total,
        SUM(stm.aerial_duels_won)   AS aerial_duels_won,
        SUM(stm.aerial_duels_total) AS aerial_duels_total,

        -- ===== UNIQUE_SOFASCORE — long balls / crosses =====
        SUM(stm.accurate_long_balls) AS accurate_long_balls,
        SUM(stm.total_long_balls)    AS total_long_balls,
        SUM(stm.accurate_crosses)    AS accurate_crosses,
        SUM(stm.total_crosses)       AS total_crosses

    FROM iceberg.silver.sofascore_team_match stm
    INNER JOIN xref_ss xs
        ON  xs.ss_team_name = stm.team_id
        AND xs.league       = stm.league
        AND xs.season_slug  = stm.season
    WHERE stm.team_id IS NOT NULL
    GROUP BY xs.canonical_id, stm.league, stm.season
),

ss_team_season AS (
    SELECT
        canonical_id,
        CAST(appearances    AS INTEGER) AS appearances,
        minutes_played,
        CAST(goals          AS INTEGER) AS goals,
        CAST(goals_conceded AS INTEGER) AS goals_conceded,
        CAST(assists        AS INTEGER) AS assists,
        CAST(yellow_cards    AS INTEGER) AS yellow_cards,
        CAST(red_cards       AS INTEGER) AS red_cards,
        CAST(fouls_committed AS INTEGER) AS fouls_committed,
        CAST(offsides        AS INTEGER) AS offsides,
        CAST(total_shots     AS INTEGER) AS total_shots,
        CAST(shots_on_target AS INTEGER) AS shots_on_target,
        CAST(interceptions AS INTEGER) AS interceptions,
        CAST(tackles_won   AS INTEGER) AS tackles_won,
        CAST(total_passes    AS INTEGER) AS total_passes,
        CAST(accurate_passes AS INTEGER) AS accurate_passes,
        CASE
            WHEN total_passes > 0
                THEN ROUND(100.0 * accurate_passes / total_passes, 2)
            ELSE NULL
        END                              AS accurate_passes_pct,
        ROUND(possession_pct_avg, 2) AS possession_pct_avg,
        ROUND(expected_goals,         2) AS expected_goals,
        ROUND(expected_goals_against, 2) AS expected_goals_against,
        CAST(corner_kicks AS INTEGER) AS corner_kicks,
        CAST(ground_duels_won   AS INTEGER) AS ground_duels_won,
        CAST(ground_duels_total AS INTEGER) AS ground_duels_total,
        CASE
            WHEN ground_duels_total > 0
                THEN ROUND(100.0 * ground_duels_won / ground_duels_total, 2)
            ELSE NULL
        END                                 AS ground_duels_won_pct,
        CAST(aerial_duels_won   AS INTEGER) AS aerial_duels_won,
        CAST(aerial_duels_total AS INTEGER) AS aerial_duels_total,
        CASE
            WHEN aerial_duels_total > 0
                THEN ROUND(100.0 * aerial_duels_won / aerial_duels_total, 2)
            ELSE NULL
        END                                 AS aerial_duels_won_pct,
        CASE
            WHEN (ground_duels_total + aerial_duels_total) > 0
                THEN ROUND(
                    100.0 * (ground_duels_won + aerial_duels_won)
                          / (ground_duels_total + aerial_duels_total), 2
                )
            ELSE NULL
        END                                 AS total_duels_won_pct,
        CAST(accurate_long_balls AS INTEGER) AS accurate_long_balls,
        CAST(total_long_balls    AS INTEGER) AS total_long_balls,
        CASE
            WHEN total_long_balls > 0
                THEN ROUND(100.0 * accurate_long_balls / total_long_balls, 2)
            ELSE NULL
        END                                  AS accurate_long_balls_pct,
        CAST(accurate_crosses AS INTEGER) AS accurate_crosses,
        CAST(total_crosses    AS INTEGER) AS total_crosses,
        league,
        season
    FROM ss_match_rollup
)

SELECT
    -- ========= PK =========
    xf.canonical_id                                      AS team_id,
    xf.league                                            AS league,
    xf.season_year                                       AS season,

    -- ========= HARD_FACT — counters (COALESCE fb → us → ws → ss) =========
    -- #542: cross-source COALESCE priority rendered from source_priority.yaml.
    CAST(COALESCE(fb.mp, us.games_played, ws.matches_seen, ss.appearances) AS BIGINT) AS matches,
    CAST(COALESCE(fb.minutes, ss.minutes_played) AS BIGINT) AS minutes,
    CAST(COALESCE(fb.goals, us.goals, ss.goals) AS BIGINT) AS goals,
    CAST(COALESCE(fb.gk_goals_against, us.goals_against, ss.goals_conceded) AS BIGINT) AS goals_against,
    CAST(COALESCE(fb.assists, ss.assists) AS BIGINT) AS assists,
    CAST(COALESCE(fb.yellow_cards, ss.yellow_cards) AS BIGINT) AS yellow_cards,
    CAST(COALESCE(fb.red_cards, ss.red_cards) AS BIGINT) AS red_cards,
    CAST(fb.second_yellow_cards                                                              AS BIGINT) AS second_yellow_cards,
    -- Understat не агрегирует shots count в season-rollup (только goals/xG).
    CAST(COALESCE(fb.total_shots, ws.shots_total, ss.total_shots) AS BIGINT) AS total_shots,
    CAST(COALESCE(fb.shots_on_target, ws.shots_on_target_proxy, ss.shots_on_target) AS BIGINT) AS shots_on_target,
    CAST(COALESCE(fb.fouls_committed, ws.fouls_committed, ss.fouls_committed) AS BIGINT) AS fouls_committed,
    CAST(fb.fouls_drawn                                                                       AS BIGINT) AS fouls_drawn,
    CAST(COALESCE(fb.offsides, ss.offsides) AS BIGINT) AS offsides,
    CAST(COALESCE(fb.crosses, ss.total_crosses) AS BIGINT) AS crosses,
    CAST(COALESCE(fb.interceptions, ws.interceptions, ss.interceptions) AS BIGINT) AS interceptions,
    CAST(COALESCE(fb.tackles_won, ws.tackle_won, ss.tackles_won) AS BIGINT) AS tackles_won,
    -- #161: FBref убрал PKwon/PKcon с сезона 2025/26 → WhoScored fallback.
    CAST(COALESCE(fb.penalties_won, ws.penalties_won) AS BIGINT) AS penalties_won,
    CAST(COALESCE(fb.penalties_conceded, ws.penalties_conceded) AS BIGINT) AS penalties_conceded,
    CAST(fb.own_goals                                                                         AS BIGINT) AS own_goals,

    -- ========= MODELED — xG/xA (Understat primary per RX2; SS fallback) =========
    ROUND(COALESCE(us.xg, ss.expected_goals), 2) AS expected_goals,
    ROUND(COALESCE(us.xg_against, ss.expected_goals_against), 2) AS expected_goals_against,
    -- expected_assists: FotMob was the ONLY source (#97) — typed NULL since #1590.
    CAST(NULL AS double)                                                  AS expected_assists,
    ROUND(us.xpts, 2)                                                     AS xpts,
    ROUND(us.npxg, 2) AS npxg,
    ROUND(us.npxg_against, 2)                                             AS npxg_against,

    -- ========= UNIQUE_FBREF — outfield team stats =========
    fb.players_used,
    ROUND(fb.avg_age, 1)                                  AS avg_age,
    ROUND(fb.possession, 2)                               AS possession_pct,
    ROUND(fb.goals_per_90, 2)                             AS goals_per_90,
    ROUND(fb.goals_assists_per_90, 2)                     AS goals_assists_per_90,
    ROUND(fb.non_penalty_goals_per_90, 2)                 AS non_penalty_goals_per_90,
    ROUND(fb.shots_per_90, 2)                             AS shots_per_90,
    ROUND(fb.shot_on_target_pct, 2)                       AS shot_on_target_pct,
    ROUND(fb.goals_per_shot, 3)                           AS goals_per_shot,
    ROUND(fb.goals_per_shot_on_target, 3)                 AS goals_per_shot_on_target,
    fb.complete_matches,
    fb.substitutions,
    fb.unused_subs,
    ROUND(fb.points_per_match, 2)                         AS points_per_match,
    fb.on_field_goals,
    fb.on_field_goals_against,
    fb.plus_minus,
    ROUND(fb.plus_minus_per_90, 2)                        AS plus_minus_per_90,

    -- ========= UNIQUE_FBREF — goalkeeping aggregates =========
    fb.gk_goals_against,
    fb.gk_saves,
    fb.gk_shots_on_target_against,
    fb.clean_sheets,
    fb.gk_minutes,
    ROUND(fb.save_pct, 2)                                 AS save_pct,
    fb.gk_pk_attempts_faced,
    fb.gk_pk_allowed,
    fb.gk_pk_saved,
    ROUND(fb.goals_against_per_90, 2)                     AS goals_against_per_90,

    -- ========= UNIQUE_UNDERSTAT — pressing / depth =========
    ROUND(us.ppda, 2)                                     AS ppda,
    ROUND(us.oppda, 2)                                    AS oppda,
    us.deep_completions,
    us.deep_completions_allowed,
    us.wins,
    us.draws,
    us.losses,
    us.points,

    -- ========= UNIQUE_WHOSCORED — event-style aggregates =========
    ws.pass_total,
    ws.pass_ok,
    ROUND(ws.pass_pct, 2)                                 AS pass_pct,
    ws.key_passes_ws,
    ws.takeon_att,
    ws.takeon_won,
    ROUND(ws.takeon_pct, 2)                               AS takeon_pct,
    ws.clearances,
    ws.ball_recoveries,
    -- touches_in_box: WhoScored (the FotMob fallback was removed in #1590).
    ws.touches_in_box AS touches_in_box,
    ws.defensive_actions_third,
    ROUND(ws.set_piece_share_pct, 2)                      AS set_piece_share_pct,

    -- ========= UNIQUE_SOFASCORE — duels & breakdowns =========
    ss.total_passes,
    ss.accurate_passes,
    ROUND(ss.accurate_passes_pct, 2)                      AS accurate_passes_pct,
    ROUND(ss.possession_pct_avg, 2)                       AS possession_pct_avg,
    ss.corner_kicks,
    ss.ground_duels_won,
    ss.ground_duels_total,
    ROUND(ss.ground_duels_won_pct, 2)                     AS ground_duels_won_pct,
    ss.aerial_duels_won,
    ss.aerial_duels_total,
    ROUND(ss.aerial_duels_won_pct, 2)                     AS aerial_duels_won_pct,
    ROUND(ss.total_duels_won_pct, 2)                      AS total_duels_won_pct,
    ss.accurate_long_balls,
    ss.total_long_balls,
    ROUND(ss.accurate_long_balls_pct, 2)                  AS accurate_long_balls_pct,
    ss.accurate_crosses,
    ss.total_crosses,

    -- ========= UNIQUE_FOTMOB (#97) — typed NULL since #1590 =========
    CAST(NULL AS double)                                  AS xgot,
    CAST(NULL AS integer)                                 AS big_chances,
    CAST(NULL AS integer)                                 AS big_chances_missed,
    CAST(NULL AS integer)                                 AS shots_inside_box,
    CAST(NULL AS integer)                                 AS shots_outside_box,

    -- ========= TEAM FINANCE — APL only, else NULL =========
    -- squad value (TM) + salary-sum wage bill (Capology) = APL 2025/26 only
    -- (issue #192/#195). Direct Capology team-finance ниже (#643) может покрывать
    -- до 12 сезонов APL (silver.capology_{team_payrolls,transfer_window}).
    tmf.squad_market_value_eur,
    capf.total_wage_bill_gbp,
    capf.total_wage_bill_eur,

    -- ===== DIRECT CAPOLOGY TEAM-FINANCE (issue #643) =====
    cpay.declared_payroll_gross_gbp,
    cpay.declared_payroll_gross_eur,
    cpay.declared_payroll_net_gbp,
    cpay.declared_payroll_net_eur,
    cpay.declared_payroll_adjusted_gross_gbp,
    cpay.declared_payroll_adjusted_gross_eur,
    ctr.transfer_income_gbp,
    ctr.transfer_income_eur,
    ctr.transfer_expense_gbp,
    ctr.transfer_expense_eur,
    ctr.transfer_balance_gbp,
    ctr.transfer_balance_eur,
    ctr.squad_size,
    ctr.avg_squad_age,
    ctr.foreign_count,

    -- ========= Lineage =========
    CURRENT_TIMESTAMP                                     AS _gold_created_at

FROM xref_fbref xf
INNER JOIN iceberg.silver.fbref_team_season_profile fb
    ON  fb.team    = xf.fbref_team_name
    AND fb.league  = xf.league
    AND fb.season  = xf.season_year
LEFT JOIN us_team_season us
    ON  us.team_id_canonical = xf.canonical_id
    AND us.league            = xf.league
    AND us.season            = xf.season_slug
-- WhoScored: forward-resolved via ws_canonical_id (name->canonical->numeric).
LEFT JOIN ws_canonical_id wci
    ON  wci.canonical_id = xf.canonical_id
    AND wci.league       = xf.league
    AND wci.season_slug  = xf.season_slug
LEFT JOIN ws_team_season ws
    ON  ws.team_id = wci.ws_team_id
    AND ws.league  = wci.league
    AND ws.season  = wci.season_slug
LEFT JOIN ss_team_season ss
    ON  ss.canonical_id = xf.canonical_id
    AND ss.league       = xf.league
    AND ss.season       = xf.season_slug
-- Transfermarkt squad value is already canonical team/league/season grain.
LEFT JOIN tm_finance tmf
    ON  tmf.team_id      = xf.canonical_id
    AND tmf.league       = xf.league
    AND tmf.season_slug  = xf.season_slug
-- Capology wage bill (#192): forward-resolved inside cap_finance.
LEFT JOIN cap_finance capf
    ON  capf.canonical_id = xf.canonical_id
    AND capf.league       = xf.league
    AND capf.season_slug  = xf.season_slug
-- Direct Capology team-finance (#643): Silver несёт canonical_id → JOIN напрямую
-- (без xref_cap-моста). (league, season) predicate обязателен (fan-out guard).
LEFT JOIN cap_payroll cpay
    ON  cpay.canonical_id = xf.canonical_id
    AND cpay.league       = xf.league
    AND cpay.season_slug  = xf.season_slug
LEFT JOIN cap_transfer ctr
    ON  ctr.canonical_id = xf.canonical_id
    AND ctr.league       = xf.league
    AND ctr.season_slug  = xf.season_slug
