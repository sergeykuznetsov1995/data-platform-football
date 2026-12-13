-- =============================================================================
-- Gold: fct_team_match (4-source: FBref + Understat + WhoScored + SofaScore)
-- =============================================================================
-- Long-form fact: one row per (match_id, team_id) — exactly 2 rows per match.
--
-- Used by: BI / ad-hoc analytics (производный feat_*-этаж удалён в #478).
--
-- Design contract: docs/design/gold-star-schema.md §4.1 (issue #426).
-- Columns follow the star-schema groups (context / result / shots / xG /
-- possession-passing / pressing-defence / duels / discipline). Extra context
-- columns date/gameweek/result/is_completed are kept beyond the design list
-- (scope decision in #426).
-- A "beyond-design" metric block (saves / offsides / key_passes / takeons /
-- FotMob shot mix — typed NULL since #1590) is also kept — user decision in #426 review: statistical
-- value over the narrow star minimum.
--
-- Sources:
--   iceberg.gold.dim_match                 (spine — FBref canonical)
--   iceberg.silver.fbref_match_enriched    (HARD_FACT spine)
--   iceberg.silver.understat_team_match    (#91 — xg/ppda/deep)
--   iceberg.silver.whoscored_team_match    (#92 — SPADL event aggregates)
--   iceberg.silver.sofascore_team_match    (#93 — passes/duels/corners)
--   (#1590: the FotMob source — #97 team-grain xA + xgot/big_chances/shot mix —
--    was removed with the legacy FotMob Silver; its columns stay as typed NULL
--    so the fact schema is unchanged.)
--   iceberg.silver.xref_team / xref_match  (canonical bridge per source)
--   iceberg.bronze.whoscored_schedule      (numeric↔name bridge for WS team_id)
--
-- PK: (match_id, team_id) — preserved from v1
--   match_id = FBref raw hex (== canonical for source='fbref')
--   team_id  = canonical (resolved via xref_team in dim_match)
--
-- Partitioning: (league, season)
--
-- Footguns (CLAUDE.md):
--   * xref JOIN MUST include (league, season) predicate — feedback_xref_join_season_predicate.md
--   * xref_team.season is slug '2526' for all sources after #404; dim_match.season
--     is slug too — bridge JOINs are slug = slug (no LPAD/MOD conversion needed).
--   * silver.whoscored_team_match.team_id is NUMERIC varchar ('16'), xref source_id
--     is NAME ('Liverpool'). Bridge via bronze.whoscored_schedule (numeric+name pair).
--     R5 (2026-07-03): schedule заполнен для всех сезонов 1617–2526 — WS-блок живой
--     (~100% заполненность ws-only метрик в gold); старое «only season='2021'» неактуально.
-- =============================================================================

WITH
-- ===== xref bridges per source =====
-- FBref team xref: season is slug '2425' after #404 — used only for completeness
-- (dim_match already exposes canonical team_id, so we don't strictly need this CTE
-- for the spine; kept here documented for reference / symmetry with audit table).
--
-- xref_match for FBref is identity (canonical_id == fbref_match_id == dim_match.match_id),
-- so the FBref match bridge CTE is also omitted.

xref_match_us AS (
    SELECT
        canonical_id  AS match_id_canonical,
        MAX(source_id) AS us_match_id,
        league,
        season        AS season_slug
    FROM iceberg.silver.xref_match
    WHERE source = 'understat'
      AND confidence <> 'orphan'
    GROUP BY canonical_id, league, season
),

xref_team_ws AS (
    SELECT
        source_id         AS ws_team_name,
        league,
        season            AS season_slug,
        MIN(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'whoscored'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

xref_match_ws AS (
    SELECT
        canonical_id   AS match_id_canonical,
        MAX(source_id) AS ws_match_id,
        league,
        season         AS season_slug
    FROM iceberg.silver.xref_match
    WHERE source = 'whoscored'
      AND confidence <> 'orphan'
    GROUP BY canonical_id, league, season
),

xref_team_ss AS (
    SELECT
        source_id         AS ss_team_name,
        league,
        season            AS season_slug,
        MIN(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'sofascore'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

xref_match_ss AS (
    SELECT
        canonical_id   AS match_id_canonical,
        MAX(source_id) AS ss_match_id,
        league,
        season         AS season_slug
    FROM iceberg.silver.xref_match
    WHERE source = 'sofascore'
      AND confidence <> 'orphan'
    GROUP BY canonical_id, league, season
),

-- ===== WS team_id NUMERIC ↔ NAME bridge =====
-- silver.whoscored_team_match.team_id is numeric ('16'); xref_team.source_id is
-- name ('Liverpool'). bronze.whoscored_schedule has both fields per row.
ws_team_name_bridge AS (
    SELECT DISTINCT
        CAST(CAST(home_team_id AS BIGINT) AS varchar) AS ws_team_id_numeric,
        home_team                                     AS ws_team_name,
        league,
        season
    FROM iceberg.bronze.whoscored_schedule_current
    WHERE home_team_id IS NOT NULL

    UNION

    SELECT DISTINCT
        CAST(CAST(away_team_id AS BIGINT) AS varchar),
        away_team,
        league,
        season
    FROM iceberg.bronze.whoscored_schedule_current
    WHERE away_team_id IS NOT NULL
),

-- Forward join ws_team_name_bridge -> xref_team_ws so multiple raw spellings
-- of the same club in one season all resolve to canonical_id without fan-out.
ws_canonical_bridge AS (
    SELECT
        xtw.canonical_id,
        wsb.league,
        wsb.season                  AS season_slug,
        MAX(wsb.ws_team_id_numeric) AS ws_team_id_numeric
    FROM ws_team_name_bridge wsb
    INNER JOIN xref_team_ws xtw
        ON  xtw.ws_team_name = wsb.ws_team_name
        AND xtw.league       = wsb.league
        AND xtw.season_slug  = wsb.season
    GROUP BY xtw.canonical_id, wsb.league, wsb.season
),

-- Forward join sofascore_team_match -> xref_team_ss per match so every raw
-- spelling in a season resolves to canonical_id without dropping matches or
-- fanning out.
ss_match_team_bridge AS (
    SELECT
        stm.match_id,
        xts.canonical_id,
        stm.league,
        stm.season            AS season_slug,
        MAX(stm.team_id)      AS ss_team_name
    FROM iceberg.silver.sofascore_team_match stm
    INNER JOIN xref_team_ss xts
        ON  xts.ss_team_name = stm.team_id
        AND xts.league       = stm.league
        AND xts.season_slug  = stm.season
    GROUP BY stm.match_id, xts.canonical_id, stm.league, stm.season
),

-- ===== v1 spine — FBref home + away (preserved as-is) =====
home AS (
    SELECT
        dm.match_id,
        dm.match_date      AS date,  -- #425: dim_match renamed date->match_date; output keeps `date`
        dm.season,
        dm.league,
        dm.gameweek,
        dm.home_team_id    AS team_id,
        dm.away_team_id    AS opponent_id,
        TRUE               AS is_home,
        m.home_score       AS goals_for,
        m.away_score       AS goals_against,
        m.home_shots       AS shots,
        m.home_sot         AS shots_on_target,
        m.home_possession  AS possession,
        m.home_yellow_cards AS yellow_cards,
        m.home_red_cards   AS red_cards,
        m.home_saves       AS saves,
        dm.is_completed,
        dm.is_knockout
    FROM iceberg.gold.dim_match dm
    JOIN iceberg.silver.fbref_match_enriched m ON m.match_id = dm.match_id
),
away AS (
    SELECT
        dm.match_id,
        dm.match_date      AS date,  -- #425: same rename as `home` CTE
        dm.season,
        dm.league,
        dm.gameweek,
        dm.away_team_id    AS team_id,
        dm.home_team_id    AS opponent_id,
        FALSE              AS is_home,
        m.away_score       AS goals_for,
        m.home_score       AS goals_against,
        m.away_shots       AS shots,
        m.away_sot         AS shots_on_target,
        m.away_possession  AS possession,
        m.away_yellow_cards AS yellow_cards,
        m.away_red_cards   AS red_cards,
        m.away_saves       AS saves,
        dm.is_completed,
        dm.is_knockout
    FROM iceberg.gold.dim_match dm
    JOIN iceberg.silver.fbref_match_enriched m ON m.match_id = dm.match_id
),
unioned AS (
    SELECT * FROM home
    UNION ALL
    SELECT * FROM away
),

-- #404: dim_match.season is slug now ('2425'), so season_slug is just a
-- passthrough alias — kept so the cross-source bridge JOINs below read unchanged.
-- #913 Phase 3: is_knockout from dim_match used to NULL points for WC knockout.
unioned_with_slug AS (
    SELECT
        u.*,
        u.season AS season_slug
    FROM unioned u
)

SELECT
    -- ===== PK / FK =====
    u.match_id,
    u.team_id,
    u.opponent_id,

    -- ===== Context (design + derived-tier extras) =====
    u.is_home,
    u.date,
    u.gameweek,
    u.is_completed,

    -- ===== Result =====
    u.goals_for,
    u.goals_against,
    -- #452: explicit `<` branch instead of ELSE — NULL goals (unplayed
    -- matches, is_completed = FALSE) fall through to NULL, not 0/'L'.
    -- #913 Phase 3: points meaningless for knockout (WC etc.); NULL when is_knockout.
    CASE
        WHEN u.is_knockout THEN NULL
        WHEN u.goals_for > u.goals_against THEN 3
        WHEN u.goals_for = u.goals_against THEN 1
        WHEN u.goals_for < u.goals_against THEN 0
    END AS points,
    CASE
        WHEN u.goals_for > u.goals_against THEN 'W'
        WHEN u.goals_for = u.goals_against THEN 'D'
        WHEN u.goals_for < u.goals_against THEN 'L'
    END AS result,

    -- ===== Shots =====
    u.shots,
    u.shots_on_target,
    CAST(NULL AS integer)                                         AS shots_in_box,  -- FotMob-only, NULL since #1590
    CAST(NULL AS integer)                                         AS big_chances,   -- FotMob-only, NULL since #1590

    -- ===== Expected metrics (Understat primary per RX2; SS fallback) =====
    -- #437: xg/npxg/xga COALESCE priority rendered from source_priority.yaml.
    ROUND(COALESCE(us.xg, ss.expected_goals), 4) AS xg,
    ROUND(us.npxg, 4) AS npxg,
    ROUND(COALESCE(us.xg_against, ss.expected_goals_against), 4) AS xga,
    -- xgot / xa: FotMob was the ONLY source (#97) — typed NULL since #1590.
    CAST(NULL AS double)                                          AS xgot,
    CAST(NULL AS double)                                          AS xa,

    -- ===== Possession / passing =====
    u.possession                                                  AS possession_pct,
    -- SofaScore official match stats primary; WhoScored SPADL aggregate fallback
    -- (WS block is NULL for current seasons until #120).
    COALESCE(ss.total_passes, ws.pass_total) AS passes,
    COALESCE(ss.accurate_passes_pct, ws.pass_pct) AS pass_accuracy_pct,
    -- touches_in_box: WhoScored (the FotMob fallback was removed in #1590).
    ws.touches_in_box AS touches_in_box,
    us.deep_completions,

    -- ===== Pressing / defence =====
    us.ppda,
    COALESCE(ss.total_tackles, ws.tackle_att) AS tackles,
    COALESCE(ss.interceptions, ws.interceptions) AS interceptions,
    CAST(NULL AS integer)                                         AS clearances,  -- FotMob-only, NULL since #1590
    ws.ball_recoveries,

    -- ===== Duels (SofaScore only) =====
    ss.ground_duels_won_pct,
    ss.aerial_duels_won_pct,

    -- ===== Discipline / set pieces =====
    ss.fouls,
    u.yellow_cards,
    u.red_cards,
    ss.corner_kicks                                               AS corners,

    -- ===== Beyond-design enrichment (#426 scope revision) =====
    -- Метрики сверх минимального списка дизайна §4.1 — возвращены по решению
    -- пользователя. Clean-имена вместо суффиксованных (offsides_ss, key_passes_ws).
    u.saves,
    ss.offsides,
    ws.key_passes_ws                                              AS key_passes,
    ws.takeon_att,
    ws.takeon_won,
    -- FotMob shot mix — typed NULL since #1590.
    CAST(NULL AS integer)                                         AS big_chances_missed,
    CAST(NULL AS integer)                                         AS shots_outside_box,
    CAST(NULL AS integer)                                         AS blocked_shots,
    CAST(NULL AS integer)                                         AS shots_off_target,

    -- ===== Partition keys (LAST in SELECT) =====
    u.league,
    u.season

FROM unioned_with_slug u

-- ===== Understat bridge (LEFT) =====
-- silver.understat_team_match already exposes team_id_canonical (resolved inside
-- the Silver SQL), so we only need a match-bridge here.
LEFT JOIN xref_match_us xmu
    ON  xmu.match_id_canonical = u.match_id
    AND xmu.league             = u.league
    AND xmu.season_slug        = u.season_slug
LEFT JOIN iceberg.silver.understat_team_match us
    ON  us.match_id          = xmu.us_match_id
    AND us.team_id_canonical = u.team_id
    AND us.league            = u.league
    AND us.season            = u.season_slug

-- ===== WhoScored bridge (LEFT, fail-soft via ws_canonical_bridge) =====
LEFT JOIN ws_canonical_bridge wcb
    ON  wcb.canonical_id = u.team_id
    AND wcb.league       = u.league
    AND wcb.season_slug  = u.season_slug
LEFT JOIN xref_match_ws xmw
    ON  xmw.match_id_canonical = u.match_id
    AND xmw.league             = u.league
    AND xmw.season_slug        = u.season_slug
LEFT JOIN iceberg.silver.whoscored_team_match ws
    ON  ws.match_id = xmw.ws_match_id
    AND ws.team_id  = wcb.ws_team_id_numeric
    AND ws.league   = u.league
    AND ws.season   = u.season_slug

-- ===== SofaScore bridge (LEFT, forward-resolved via ss_match_team_bridge) =====
LEFT JOIN xref_match_ss xms
    ON  xms.match_id_canonical = u.match_id
    AND xms.league             = u.league
    AND xms.season_slug        = u.season_slug
LEFT JOIN ss_match_team_bridge smtb
    ON  smtb.match_id     = xms.ss_match_id
    AND smtb.canonical_id = u.team_id
    AND smtb.league       = u.league
    AND smtb.season_slug  = u.season_slug
LEFT JOIN iceberg.silver.sofascore_team_match ss
    ON  ss.match_id = xms.ss_match_id
    AND ss.team_id  = smtb.ss_team_name
    AND ss.league   = u.league
    AND ss.season   = u.season_slug

-- #867: opponent_id must be filtered SYMMETRICALLY with team_id. Both come from
-- the same dim_match pair (home_team_id / away_team_id), mirrored per side; a
-- xref_team miss on ONE team leaves that side NULL. Filtering team_id alone drops
-- the row where the miss lands in team_id but KEEPS its twin with a NULL
-- opponent_id — the match then carries 1 row instead of 2, breaking
-- star_grain[fct_team_match=2rows/match] and no_nulls(opponent_id) at once.
-- Dropping the match whole keeps "exactly 2 rows per match" true by construction;
-- star_coverage[dim_match->fct_team_match] surfaces the dropped matches.
WHERE u.match_id    IS NOT NULL
  AND u.team_id     IS NOT NULL
  AND u.opponent_id IS NOT NULL
