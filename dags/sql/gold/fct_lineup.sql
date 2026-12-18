-- =============================================================================
-- Gold: fct_lineup
-- =============================================================================
-- Per-player lineup entries unified across FBref, SofaScore, WhoScored (#693).
-- Legacy lineup branches removed pending native Silver cutovers:
--   * FotMob (priority slot 3) — removed in #1590.
--   * ESPN soccerdata (priority slot 5) — removed in #2708.
--
-- Sources:
--   iceberg.silver.fbref_match_lineups   — primary (complete coverage)
--   iceberg.silver.sofascore_player_match_aggregate — full lineup source (#693):
--                                          real player_id (resolves via
--                                          xref_player), native
--                                          is_starter/is_captain/position
--   iceberg.silver.whoscored_lineup      — inferred lineup source (#693): real
--                                          player_id + is_starter (appeared & not
--                                          subbed-on); position/captain/jersey NULL
--   iceberg.silver.xref_match            — match_id resolution
--   iceberg.silver.xref_team             — team alias canonicalisation
--   iceberg.silver.xref_player           — player canonical id
--
-- Design contract: docs/design/gold-star-schema.md §4.5 (issue #426).
-- PK:           (match_id, player_id)
-- Partitioning: (league, season)  — applied externally by Python CTAS.
--
-- =============================================================================
-- ADR — match_id & player_id resolution
-- =============================================================================
--   * FBref rows     -> JOIN silver.xref_match (source='fbref') for canonical_id
--                       (1:1, exact, lossless), LEFT JOIN xref_team_dedup and
--                       xref_player_dedup (source='fbref').
--   * SofaScore rows -> LEFT JOIN silver.xref_match (source='sofascore',
--                       confidence<>'orphan'), falling back to 'ss_' || match_id
--                       for non-spine matches; team via xref_team, player via
--                       xref_player_dedup.
--   * WhoScored rows -> LEFT JOIN silver.xref_match (source='whoscored',
--                       confidence<>'orphan'), falling back to 'ws_' || match_id;
--                       team via xref_team, player via xref_player_dedup.
--
-- =============================================================================
-- ADR — Dedup priority FBref > SofaScore > WhoScored (#693, #1590, #2708)
-- =============================================================================
--   When the same (match, player) is covered by multiple sources we keep the
--   most complete one. Priority by schema richness:
--     1 FBref     — real player_id + jersey_number + position + is_starter
--     2 SofaScore — real player_id + position + is_starter + native is_captain
--                   (no jersey); cross-source dedup against FBref fires via the
--                   shared canonical_id
--     3 (FotMob — removed in #1590)
--     4 WhoScored — real player_id + is_starter only (#693)
--     5 (ESPN legacy soccerdata — removed in #2708)
--   Implementation: ROW_NUMBER() OVER (PARTITION BY ... ORDER BY
--   source_priority ASC, _bronze_ingested_at DESC). Tie-breaker on
--   _bronze_ingested_at retains the freshest row within a single source.
--
-- =============================================================================
-- Output schema (frozen — star design §4.5)
-- =============================================================================
--   match_id              varchar  -- via xref_match (or source-prefixed orphan id)
--   team_id               varchar  -- via xref_team — NULL-tolerant on FBref spine
--   player_id             varchar  -- via xref_player; NULL when unresolved/out-of-scope
--   is_starter            boolean
--   position              varchar  -- raw passthrough — no canonicalisation in MVP
--                                     (FBref Silver also keeps raw position;
--                                      dim_position deferred until used)
--   jersey_number         integer  -- NULL on SofaScore / WhoScored rows
--   is_captain            boolean  -- native on SofaScore rows (#693); FBref rows
--                                     enriched via the SofaScore captain bridge (#439).
--                                     NULL = no coverage (players absent from
--                                     SofaScore /lineups)
--   lineup_source         varchar  -- 'fbref' | 'sofascore' | 'whoscored' (winner after dedup)
--   lineup_version        varchar  -- literal 'v1' (schema versioning hook)
--   league                varchar
--   season                varchar  -- UNIFIED 4-char slug 'YYYY' (e.g. '2425' for 2024-25 season)
--                                     #404: every Silver/xref/gold season is now the varchar
--                                     slug, so branches read the slug from Silver and pass
--                                     it through — no per-file format()/mod() conversion. Output
--                                     is comparable to ``fct_event.season`` / ``fct_shot.season``
--                                     / ``xref_team.season`` (all varchar slug).
--
--   _silver_created_at    -- NOT projected here; obvyazka adds it.
-- =============================================================================

WITH
-- ============================================================================
-- 1) Deduplicated xref lookups
-- ============================================================================
-- Collapse silver.xref_player (PK source, source_id, season) to one row per
-- (source, source_id) so the player JOINs below stay 1:1 — see the
-- rationale on that JOIN. Mirrors the fix pattern in fct_shot.sql (#204).
xref_player_dedup AS (
    SELECT source, source_id, ARBITRARY(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_player
    GROUP BY source, source_id
),
-- #729: Collapse silver.xref_team (PK source, source_id, league, season) to one
-- row per (source, source_id, league) so the FBref team JOIN below stays
-- season-agnostic — mirrors xref_team_dedup in fct_shot.sql. WHY: xref_team
-- carries a team's SHORT name ('Tottenham') only for the season(s) the bronze
-- schedule emitted it (currently 2526); older seasons hold only the FULL name
-- ('Tottenham Hotspur'). fbref_match_lineups.team uses the short spelling for
-- 1617/2425, so a season-keyed JOIN missed 2967 rows → NULL team_id, breaking
-- the no_nulls(team_id) ERROR gate. canonical_id is season-stable (alias mapping
-- doesn't change across years; 0 fbref source_id maps to >1 canonical), so
-- ARBITRARY is safe and the season key is unnecessary. confidence='orphan'
-- excluded here so the JOIN never leaks a 'fb_<slug>' pseudo-canonical (#506).
xref_team_dedup AS (
    SELECT source, source_id, league, ARBITRARY(canonical_id) AS canonical_id
    FROM iceberg.silver.xref_team
    WHERE confidence <> 'orphan'
    GROUP BY source, source_id, league
),

-- ============================================================================
-- 2) FBref source rows — match_id via silver.xref_match (source='fbref')
-- ============================================================================
fbref_resolved AS (
    SELECT
        -- xref_match canonical_id == FBref match_id for source='fbref'.
        -- LEFT JOIN tolerates rows where Bronze schedule hasn't been ingested
        -- yet (lineup arrives before schedule for fresh fixtures); fall back
        -- to the raw match_id so the row is preserved.
        COALESCE(xm.canonical_id, fl.match_id)         AS match_id_canonical,
        xt.canonical_id                                AS team_id_canonical,
        xp.canonical_id                                AS player_id_canonical,
        fl.player                                      AS player_name,
        fl.is_starter                                  AS is_starter,
        fl.position                                    AS position_canonical,
        fl.jersey_number                               AS jersey_number,
        -- FBref lineups carry no captaincy → NULL; enriched downstream via the
        -- SofaScore captain bridge (#439). Column present so the UNION aligns.
        CAST(NULL AS boolean)                          AS is_captain,
        fl._bronze_ingested_at                         AS _bronze_ingested_at,
        fl.league                                      AS league,
        -- #404: silver.fbref_match_lineups.season is slug ('2425') now → pass through.
        fl.season                                      AS season,
        'fbref'                                        AS lineup_source,
        1                                              AS source_priority,
        fl.player_id                                   AS _raw_player_id_for_dedup
    FROM iceberg.silver.fbref_match_lineups fl
    INNER JOIN iceberg.gold.dim_match match_scope
        ON match_scope.match_id = fl.match_id
    LEFT JOIN iceberg.silver.xref_match xm
        ON xm.source    = 'fbref'
       AND xm.source_id = fl.match_id
       AND xm.league    = fl.league
       AND xm.season    = fl.season
    -- #729: season-agnostic dedup. fbref_match_lineups.team carries short names
    -- (Tottenham / West Ham / Nottingham / Newcastle) that xref_team only holds
    -- for season 2526, so the old season-keyed JOIN dropped 2967 older-season
    -- rows to NULL team_id. xref_team_dedup is one row per (source, source_id,
    -- league) with confidence='orphan' already filtered.
    LEFT JOIN xref_team_dedup xt
        ON xt.source    = 'fbref'
       AND xt.source_id = fl.team
       AND xt.league    = fl.league
    -- xref_player_dedup (NOT raw silver.xref_player): xref_player PK is
    -- (source, source_id, season), so a raw JOIN on (source, source_id) fans
    -- out 1.5-4× over a player's seasons (#205; same footgun fixed in
    -- fct_shot.sql #204). A season predicate would remove the fan-out but
    -- ALSO drop ~36% of canonical assignments — FBref canonical_id is
    -- 'fb_' || player_id (season-independent), so a player resolved only in
    -- one in-scope season legitimately carries that canonical_id on lineup
    -- rows for seasons outside resolver scope. The dedup CTE collapses to one
    -- row per (source, source_id) via ARBITRARY (safe: 0 FBref source_id maps
    -- to >1 canonical_id), eliminating the fan-out while preserving coverage.
    LEFT JOIN xref_player_dedup xp
        ON xp.source    = 'fbref'
       AND xp.source_id = fl.player_id
),

-- ============================================================================
-- 3b) SofaScore source rows (#693) — full lineup source, not just the captain
--     overlay. SofaScore players resolve to a REAL canonical via
--     xref_player (source='sofascore'), so cross-source dedup fires
--     (FBref wins via source_priority). For match_id:
--     resolve via xref_match (confidence<>'orphan'), else fall back to an
--     'ss_<id>' pseudo-id so SofaScore-only matches still add coverage.
--   * (league, season) predicate on BOTH xref JOINs — mandatory, else 1.5-4×
--     fan-out (xref rows are per-(source, source_id, season)).
--   * xref_player_dedup (NOT a season-predicated raw join) keeps this 1:1 and
--     preserves coverage for out-of-scope seasons — same rationale as FBref.
--   * is_starter / is_captain / position are native here (conformed in
--     silver.sofascore_player_match_aggregate from the /lineups overlay).
--   * No jersey_number in SofaScore /lineups → NULL.
--   * No player_name column in the SofaScore aggregate → NULL; only ever used
--     as the dedup fallback key, and spa.player_id (the PK) is always present.
-- ============================================================================
sofascore_resolved AS (
    SELECT
        COALESCE(xm.canonical_id, 'ss_' || spa.match_id) AS match_id_canonical,
        xt.canonical_id                                AS team_id_canonical,
        xp.canonical_id                                AS player_id_canonical,
        CAST(NULL AS varchar)                          AS player_name,
        spa.is_starter                                 AS is_starter,
        spa.position                                   AS position_canonical,
        CAST(NULL AS integer)                          AS jersey_number,
        spa.is_captain                                 AS is_captain,
        spa._bronze_ingested_at                        AS _bronze_ingested_at,
        spa.league                                     AS league,
        spa.season                                     AS season,         -- #404 slug '2526'
        'sofascore'                                    AS lineup_source,
        2                                              AS source_priority,
        spa.player_id                                  AS _raw_player_id_for_dedup
    FROM iceberg.silver.sofascore_player_match_aggregate spa
    LEFT JOIN iceberg.silver.xref_match xm
        ON  xm.source     = 'sofascore'
       AND xm.source_id   = spa.match_id
       AND xm.league      = spa.league
       AND xm.season      = spa.season
       AND xm.confidence <> 'orphan'
    LEFT JOIN iceberg.silver.xref_team xt
        ON  xt.source     = 'sofascore'
       AND xt.source_id   = spa.team_name        -- xref_team source_id = team NAME
       AND xt.league      = spa.league
       AND xt.season      = spa.season
       AND xt.confidence <> 'orphan'
    LEFT JOIN xref_player_dedup xp
        ON  xp.source     = 'sofascore'
       AND xp.source_id   = spa.player_id
),

-- ============================================================================
-- 3d) WhoScored source rows (#693) — lineup INFERRED from the event stream
--     (silver.whoscored_lineup): a player who appeared and was not subbed on
--     started. Thinnest source: real player_id + is_starter only; position /
--     is_captain / jersey_number are NOT derivable from WhoScored events → NULL.
--   * match via xref_match (source='whoscored', source_id = WhoScored game_id),
--     else 'ws_<id>' pseudo-id fallback.
--   * team via xref_team (source_id = team NAME; silver already resolved the
--     numeric team_id → name through whoscored_schedule).
--   * (league, season) predicate on BOTH xref JOINs.
-- ============================================================================
whoscored_resolved AS (
    SELECT
        COALESCE(xm.canonical_id, 'ws_' || wl.match_id) AS match_id_canonical,
        xt.canonical_id                                AS team_id_canonical,
        xp.canonical_id                                AS player_id_canonical,
        CAST(NULL AS varchar)                          AS player_name,
        wl.is_starter                                  AS is_starter,
        wl.position                                    AS position_canonical,  -- NULL
        wl.jersey_number                               AS jersey_number,       -- NULL
        wl.is_captain                                  AS is_captain,          -- NULL
        wl._bronze_ingested_at                         AS _bronze_ingested_at,
        wl.league                                      AS league,
        wl.season                                      AS season,              -- slug '2526'
        'whoscored'                                    AS lineup_source,
        4                                              AS source_priority,
        wl.player_id                                   AS _raw_player_id_for_dedup
    FROM iceberg.silver.whoscored_lineup wl
    LEFT JOIN iceberg.silver.xref_match xm
        ON  xm.source     = 'whoscored'
       AND xm.source_id   = wl.match_id
       AND xm.league      = wl.league
       AND xm.season      = wl.season
       AND xm.confidence <> 'orphan'
    LEFT JOIN iceberg.silver.xref_team xt
        ON  xt.source     = 'whoscored'
       AND xt.source_id   = wl.team_name        -- xref_team source_id = team NAME
       AND xt.league      = wl.league
       AND xt.season      = wl.season
       AND xt.confidence <> 'orphan'
    LEFT JOIN xref_player_dedup xp
        ON  xp.source     = 'whoscored'
       AND xp.source_id   = wl.player_id
),

-- ============================================================================
-- 4) UNION + dedup
-- ============================================================================
all_lineups AS (
    SELECT * FROM fbref_resolved
    UNION ALL
    SELECT * FROM sofascore_resolved
    UNION ALL
    SELECT * FROM whoscored_resolved
),

dedup AS (
    SELECT
        all_lineups.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                match_id_canonical,
                -- Dedup key precedence:
                --   1. player_id_canonical when present  -> enables
                --      cross-source dedup (FBref wins via source_priority).
                --   2. otherwise (lineup_source || team || raw_native_id) ->
                --      keeps namesake / unresolved players distinct WITHIN
                --      a source.
                --
                -- xref_player has limited season coverage today (only
                -- competitions.yaml seasons are resolved — see
                -- project_medallion_e1.md). For seasons outside the
                -- resolver scope, FBref player_id_canonical is NULL even
                -- though fl.player_id is valid; falling back to
                -- player_id_canonical alone would collapse all such
                -- "unresolved" FBref players in a match into one bucket.
                CASE
                    WHEN player_id_canonical IS NOT NULL
                        THEN player_id_canonical
                    ELSE
                        lineup_source || ':' ||
                        COALESCE(team_id_canonical, '?') || ':' ||
                        COALESCE(_raw_player_id_for_dedup, player_name, '?')
                END
            ORDER BY
                source_priority ASC,
                _bronze_ingested_at DESC
        ) AS rn
    FROM all_lineups
),

-- ============================================================================
-- 5) SofaScore captain bridge (#439)
-- ============================================================================
-- Neither FBref nor ESPN lineup feeds carry captaincy; SofaScore /lineups do
-- (silver.sofascore_player_match_aggregate.is_captain, conformed to boolean).
-- Resolve the SofaScore (match, player) to the SAME canonical ids fct_lineup
-- already keys on, then LEFT JOIN below. Coverage is FBref-only in practice:
-- ESPN rows have player_id_canonical = NULL (no ESPN resolver), so the
-- player-id equality never matches and they stay is_captain = NULL.
--   * (league, season) predicate on BOTH xref JOINs — mandatory, else 1.5-4×
--     fan-out (xref rows are per-(source, source_id, season)).
--   * confidence <> 'orphan' on xref_match — a SofaScore-orphan match resolves
--     to 'ss_<id>' which never equals a FBref hex anyway; filter is the
--     xref contract (#506) and trims the bridge early.
--   * GROUP BY (match, player) + MAX(is_captain) — one captaincy verdict per
--     resolved pair (true wins over false; both win over an absent overlay).
sofascore_captain AS (
    SELECT
        xm.canonical_id                  AS match_id_canonical,
        xp.canonical_id                  AS player_id_canonical,
        MAX(spa.is_captain)              AS is_captain
    FROM iceberg.silver.sofascore_player_match_aggregate spa
    JOIN iceberg.silver.xref_match xm
        ON xm.source     = 'sofascore'
       AND xm.source_id  = spa.match_id
       AND xm.league     = spa.league
       AND xm.season     = spa.season
       AND xm.confidence <> 'orphan'
    JOIN iceberg.silver.xref_player xp
        ON xp.source     = 'sofascore'
       AND xp.source_id  = spa.player_id
       AND xp.league     = spa.league
       AND xp.season     = spa.season
    WHERE spa.is_captain IS NOT NULL
    GROUP BY 1, 2
),

-- ============================================================================
-- 6) FBref-covered matches — drop redundant non-FBref duplicates (#819)
-- ============================================================================
-- For a match FBref already covers, the FBref lineup is authoritative and
-- complete (see ADR "Dedup priority FBref > SofaScore > …"). A non-FBref row
-- for the SAME match whose player did NOT resolve to a real 'fb_' canonical is
-- a pure duplicate: its player key (NULL / source-prefixed orphan) differs from
-- the FBref twin, so cross-source dedup cannot collapse it and it survives only
-- to inflate the player_id NULL/orphan share. These are the bulk of fct_lineup
-- FK orphans (#819: ~109k fotmob/espn rows sit in FBref-covered matches because
-- xref_player has a per-season coverage gradient and never resolves them).
-- Resolved non-FBref rows ('fb_…') and rows in matches FBref does NOT cover are
-- KEPT — they add real coverage. Note the bridge itself is NOT broken: before
-- dedup ~93-99% of sofascore/whoscored/espn rows DO resolve, they just win
-- under lineup_source='fbref' via source_priority.
fbref_covered_matches AS (
    SELECT DISTINCT match_id_canonical
    FROM fbref_resolved
)

SELECT
    d.match_id_canonical            AS match_id,
    d.team_id_canonical             AS team_id,
    d.player_id_canonical           AS player_id,
    d.is_starter,
    d.position_canonical            AS position,
    d.jersey_number,
    -- is_captain: native captain of the winning source first (SofaScore rows
    -- carry it from /lineups; #693), then the SofaScore captain bridge as a
    -- fallback for FBref rows (#439). NULL where neither covers the player
    -- (all ESPN rows, plus FBref players absent from SofaScore /lineups).
    COALESCE(d.is_captain, sc.is_captain)  AS is_captain,
    d.lineup_source,
    'v1'                            AS lineup_version,
    d.league,
    d.season
FROM dedup d
LEFT JOIN sofascore_captain sc
       ON sc.match_id_canonical  = d.match_id_canonical
      AND sc.player_id_canonical = d.player_id_canonical
LEFT JOIN fbref_covered_matches fcm
       ON fcm.match_id_canonical = d.match_id_canonical
WHERE d.rn = 1
  AND d.match_id_canonical IS NOT NULL
  -- #828: a lineup row whose team did not resolve in xref_team has no dim_team
  -- FK and is unusable (surfaced by a stray sofascore 2024-25 sample with no
  -- xref_team aliases / no FBref bridge yet; #711 backfill will resolve it).
  -- FBref is the spine and always carries its own team, so a NULL there stays a
  -- gate ERROR rather than being silently dropped.
  AND NOT (d.lineup_source <> 'fbref' AND d.team_id_canonical IS NULL)
  -- #819: drop redundant non-FBref rows in FBref-covered matches whose player
  -- did not resolve to a real 'fb_' canonical (NULL or source-prefixed orphan).
  -- FBref already carries the authoritative lineup for those matches, so the
  -- unresolved twin only inflates the player_id NULL/orphan share. Resolved
  -- ('fb_…') rows and rows in FBref-uncovered matches are untouched.
  AND NOT (
            d.lineup_source <> 'fbref'
        AND fcm.match_id_canonical IS NOT NULL
        AND (d.player_id_canonical IS NULL
             OR d.player_id_canonical NOT LIKE 'fb\_%' ESCAPE '\')
  )
