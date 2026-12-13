-- =============================================================================
-- Gold: fct_player_unavailable
-- =============================================================================
-- One row per (match_id, player_id) — players unavailable (confirmed absences)
-- for a given match. Sourced from WhoScored.
--
-- Design contract: docs/design/gold-star-schema.md §4.6 (issue #426).
--   reason — enum injury | suspension | other (raw source label kept in detail).
--   PK verified duplicate-free on (match_id, player_id) pre-cutover (#426 step 0).
--
-- #703: dropped legacy gold.entity_xref breadcrumbs — this file never read it;
--   it bridges via dim_match/dim_team + the silver.xref_team canonical slug
--   universe. entity_xref physical drop = followup #211.
--
-- Sources:
--   iceberg.silver.whoscored_player_unavailable  — primary
--   iceberg.gold.dim_match                       — cross-source match bridge
--   iceberg.gold.dim_team                        — team_id validation
--   iceberg.gold.dim_player                      — player_id resolution
--
-- Cross-source resolution (architectural decisions D2 + D4):
--   * match_id: Silver `match_id` is the WhoScored `game` string, NOT the FBref
--     hex slug used by dim_match. We bridge via (match_date, home_slug, away_slug)
--     using the same canonical-slug algorithm that produces dim_match team_id
--     (the FBref-canonical slug universe surfaced by `silver.xref_team`).
--
--   * team_id: canonical slug of the WhoScored team name. Mismatches (e.g.
--     "Wolverhampton" vs "Wolves") surface as NULL team_id and are tracked via
--     the DQ coverage check; future _team_aliases work fixes them.
--
--   * player_id: LEFT JOIN to dim_player by (player_name, season).
--     On miss — synthetic `'ws_' || ws_player_id` so orphan players are NOT
--     lost (D4). ref_integrity on player_id is intentionally NOT
--     enforced (E1 xref_player not yet built).
--
-- PK (logical): (match_id, player_id)
-- =============================================================================

WITH xt_ws AS (
    SELECT
        source_id,
        league,
        season,
        MIN(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE source = 'whoscored'
      AND confidence <> 'orphan'
    GROUP BY source_id, league, season
),

xp_ws AS (
    SELECT
        source_id,
        league,
        season,
        MIN(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_player
    WHERE source = 'whoscored'
      AND COALESCE(confidence, 'exact') <> 'orphan'
    GROUP BY source_id, league, season
),

u AS (
    -- Resolve WhoScored team_name through silver.xref_team (non-orphan) first,
    -- falling back to the diacritic-stripped canonical slug (issue #215).
    -- Also normalise ws_player_id through BIGINT so float-encoded IDs
    -- (95408.0 / '95408.0') never emit 'ws_95408.0'.
    SELECT
        wpu.match_date,
        wpu.league,
        wpu.season,
        wpu.team_name,
        wpu.ws_player_id,
        COALESCE(
            CAST(TRY_CAST(wpu.ws_player_id AS BIGINT) AS VARCHAR),
            CAST(TRY_CAST(TRY_CAST(wpu.ws_player_id AS DOUBLE) AS BIGINT) AS VARCHAR),
            CAST(wpu.ws_player_id AS VARCHAR)
        ) AS ws_player_id_clean,
        wpu.player_name,
        wpu.reason,
        wpu._bronze_ingested_at,
        xt.canonical_id AS xt_team_id,
        LOWER(REGEXP_REPLACE(
            REGEXP_REPLACE(NORMALIZE(wpu.team_name, NFD), '\p{Mn}+', ''),
            '[^a-zA-Z0-9]+', '_')) AS team_slug,
        COALESCE(
            xt.canonical_id,
            LOWER(REGEXP_REPLACE(
                REGEXP_REPLACE(NORMALIZE(wpu.team_name, NFD), '\p{Mn}+', ''),
                '[^a-zA-Z0-9]+', '_'))
        ) AS team_key
    FROM iceberg.silver.whoscored_player_unavailable wpu
    LEFT JOIN xt_ws xt
        ON  xt.source_id = wpu.team_name
        AND xt.league    = wpu.league
        AND xt.season    = wpu.season
    WHERE wpu.match_id   IS NOT NULL
      AND wpu.match_date IS NOT NULL
),

u_resolved AS (
    SELECT
        u.*,
        dm.match_id AS fbref_match_id
    FROM u
    LEFT JOIN iceberg.gold.dim_match dm
        ON  dm.match_date = u.match_date  -- #425: dim_match renamed date->match_date
        AND dm.league     = u.league
        -- #404: dim_match.season is slug now → direct season equality.
        AND dm.season     = u.season
        AND (
            dm.home_team_id = u.team_key
            OR dm.away_team_id = u.team_key
            OR dm.home_team_id = u.team_slug
            OR dm.away_team_id = u.team_slug
        )
),

-- Fallback name lookup when silver.xref_player has no resolved row.
dp_lookup AS (
    SELECT
        player_name,
        MIN(player_id) AS player_id
    FROM iceberg.gold.dim_player
    WHERE player_name IS NOT NULL
      AND player_id   IS NOT NULL
    GROUP BY player_name
),

projected AS (
    SELECT
        ur.fbref_match_id                                       AS match_id,
        COALESCE(dt.team_id, ur.xt_team_id)                     AS team_id,
        -- Orphan-safe player resolution (D4) — xref_player first, then dim_player,
        -- then synthetic 'ws_<clean_id>' fallback (never NULL).
        COALESCE(
            xp.canonical_id,
            dp.player_id,
            'ws_' || ur.ws_player_id_clean
        )                                                       AS player_id,
        -- reason — enum per star design §4.6. Raw WhoScored labels observed
        -- (#426 step 0): injured, suspended, other, unfit, ineligible.
        CASE
            WHEN LOWER(ur.reason) IN ('injured', 'unfit', 'injury') THEN 'injury'
            WHEN LOWER(ur.reason) IN ('suspended', 'suspension')    THEN 'suspension'
            WHEN ur.reason IS NULL                                  THEN NULL
            ELSE 'other'
        END                                                     AS reason,
        -- detail — raw source label, provenance for the enum above.
        ur.reason                                               AS detail,
        ur._bronze_ingested_at                                  AS _silver_ingested_at,
        ur.league,
        -- season — varchar slug ('2526'); all dim JOINs above are now slug = slug (#404).
        ur.season
    FROM u_resolved ur
    -- #425: dim_team is one row per club — league/season left the grain.
    LEFT JOIN iceberg.gold.dim_team dt
        ON  dt.team_id = ur.team_key
    LEFT JOIN xp_ws xp
        ON  xp.source_id = ur.ws_player_id_clean
        AND xp.league    = ur.league
        AND xp.season    = ur.season
    LEFT JOIN dp_lookup dp
        ON  dp.player_name = ur.player_name
    -- Drop rows where the cross-source bridge failed; keeps ref_integrity on match_id.
    WHERE ur.fbref_match_id IS NOT NULL
),

dedup AS (
    SELECT
        projected.*,
        ROW_NUMBER() OVER (
            PARTITION BY match_id, player_id
            ORDER BY _silver_ingested_at DESC NULLS LAST, detail ASC NULLS LAST
        ) AS rn
    FROM projected
)

SELECT
    match_id,
    team_id,
    player_id,
    reason,
    detail,
    _silver_ingested_at,
    league,
    season
FROM dedup
WHERE rn = 1
