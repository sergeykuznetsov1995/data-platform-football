-- =============================================================================
-- Silver: xref_match  (Phase B — 7-source cascade)
-- =============================================================================
-- Match-level cross-reference. FBref is the spine: `match_id` (an 8-char hex
-- assigned by FBref) is stable and globally unique. The 6 other sources are
-- bridged to that spine via the tuple
--
--     (match_date, home_canonical_id, away_canonical_id, league, season)
--
-- where home/away_canonical_id come from `silver.xref_team`. When the bridge
-- succeeds the row carries the FBref hex as canonical_id with
-- confidence='date_team_match'. When no FBref match is found, the row is
-- emitted as an orphan with a prefixed canonical_id (e.g. 'ws_<game_id>',
-- 'us_<game_id>', 'mh_<xxhash64>') and confidence='orphan' — mirrors the
-- xref_team orphan-prefix convention (xref_team.sql.j2:145-156).
--
-- DAG-integration note: T4 wraps this SELECT in
-- `CREATE TABLE iceberg.silver.xref_match AS ...` via
-- `silver_tasks.run_silver_transform()`. This file MUST stay a pure SELECT.
--
-- =============================================================================
-- Schema (frozen for E1.5 cutover)
-- =============================================================================
--   canonical_id   varchar  -- FBref match_id when bridged, '<prefix>_<id>' when orphan
--   source         varchar  -- 'fbref'|'whoscored'|'understat'|'sofascore'|
--                              'fotmob'|'matchhistory'|'espn'
--   source_id      varchar  -- raw match-id of that source (varchar form)
--   display_name   varchar  -- 'Manchester City vs Arsenal' (for debug)
--   league         varchar
--   season         varchar
--   confidence     varchar  -- 'exact'|'date_team_match'|'orphan'
--   match_score    double   -- always NULL (no fuzzy step here)
--
-- Testable invariants:
--   * PK = (canonical_id, source) — same FBref canonical can appear under
--     source='fbref' AND source='whoscored' (the bridged row); orphan rows
--     have a unique source-prefixed canonical_id per source.
--   * canonical_id is NEVER NULL.
--   * confidence ∈ {'exact', 'date_team_match', 'orphan'}.
--
-- =============================================================================
-- Bronze column-name reference (verified via DESCRIBE on 2026-05-08; mirrors
-- the table reference in xref_team.sql.j2:42-54)
-- =============================================================================
--   fbref_schedule        : match_url, date (varchar), home, away, league, season (BIGINT)
--   whoscored_schedule    : game_id (BIGINT), date (TIMESTAMP), home_team, away_team, league, season (varchar)
--   understat_schedule    : game_id (BIGINT), date (TIMESTAMP), home_team, away_team (varchar)
--   sofascore_schedule    : game_id (BIGINT), date (TIMESTAMP), home_team, away_team (varchar)
--   fotmob_matches_current: NATIVE (#930 cutover) — match_id (BIGINT! cast to varchar),
--                           utc_time (ISO varchar — legacy `date`), home_team_name,
--                           away_team_name (varchar — legacy home_team/away_team),
--                           competition_id (BIGINT → league via fotmob_league_map),
--                           source_season_key (varchar '2025/2026' → season slug)
--   matchhistory_results  : NO native match_id, match_date (TIMESTAMP), home_team, away_team (renamed via COLUMN_MAPPING), season (BIGINT)
--   espn_schedule         : game_id (BIGINT), NO date column — date prefixed in `game` column (e.g. '2026-01-06 Team-Team'); home_team, away_team (varchar), season (varchar)
--
-- Per CLAUDE.md DOUBLE-cast rule: bronze numeric ids stored as DOUBLE need
-- `CAST(CAST(x AS BIGINT) AS varchar)` to avoid scientific notation.
-- Per CLAUDE.md xref-JOIN rule: every JOIN to silver.xref_team MUST include
-- (league, season) predicates — otherwise multi-season fan-out 1.5-4×.
-- =============================================================================

WITH understat_manifest_latest AS (
    SELECT league, season, batch_id, status
    FROM (
        SELECT
            league,
            season,
            batch_id,
            status,
            ROW_NUMBER() OVER (
                PARTITION BY league, season
                ORDER BY completed_at DESC, attempt_id DESC
            ) AS rn
        FROM iceberg.ops.understat_ingest_manifest_v1
        WHERE contract_version = 'understat-bronze-v2'
    )
    WHERE rn = 1
),

derived AS (
    -- Same regex/`fut_<xxhash64>` derivation as the previous xref_match.sql
    -- and as fbref_match_enriched.sql — kept in sync so xref_match joins
    -- match_enriched 1:1 on canonical_id. Deduplicate by (match_id, league,
    -- season) ordered by _ingested_at DESC so pre-postponement dates do not
    -- survive alongside rescheduled fixtures.
    SELECT
        match_id,
        match_date,
        home,
        away,
        league,
        season
    FROM (
        SELECT
            raw.*,
            ROW_NUMBER() OVER (
                PARTITION BY raw.match_id, raw.league, raw.season
                ORDER BY raw._ingested_at DESC NULLS LAST,
                         raw.match_date DESC NULLS LAST,
                         raw.home DESC,
                         raw.away DESC
            ) AS _src_rn
        FROM (
            SELECT
                COALESCE(
                    NULLIF(REGEXP_EXTRACT(match_url, '/matches/([a-f0-9]+)/', 1), ''),
                    'fut_' || LOWER(TO_HEX(XXHASH64(TO_UTF8(
                        COALESCE(NULLIF(CAST(wk   AS varchar), ''), CAST(date AS varchar))
                        || '|' || COALESCE(CAST(season AS varchar), '')
                        || '|' || COALESCE(CAST(home   AS varchar), '')
                        || '|' || COALESCE(CAST(away   AS varchar), '')
                    ))))
                )                                    AS match_id,
                TRY_CAST(date AS date)               AS match_date,
                home,
                away,
                league,
                -- season → slug ('2425'); the match_id hash above keeps year-start (ids stable).
                -- #913 Phase 2 + YYYY-YY + full single_year tournament set
                CASE WHEN REGEXP_LIKE(TRIM(COALESCE(source_season_id, '')), '^\d{4}$')
                     THEN TRIM(source_season_id)
                     WHEN REGEXP_LIKE(TRIM(COALESCE(source_season_id, '')), '^\d{4}-\d{4}$')
                     THEN SUBSTR(TRIM(source_season_id), 3, 2) || SUBSTR(TRIM(source_season_id), 8, 2)
                     WHEN REGEXP_LIKE(TRIM(COALESCE(source_season_id, '')), '^\d{4}-\d{2}$')
                     THEN SUBSTR(TRIM(source_season_id), 3, 2) || SUBSTR(TRIM(source_season_id), 6, 2)
                     WHEN NULLIF(TRIM(source_season_id), '') IS NOT NULL
                     THEN TRIM(source_season_id)
                     WHEN league IN (
                         'INT-World Cup',
                         'INT-European Championship',
                         'INT-Africa Cup of Nations',
                         'INT-Copa America'
                     )
                     THEN LPAD(CAST(season AS varchar), 4, '0')
                     ELSE LPAD(CAST(MOD(season, 100) AS varchar), 2, '0')
                          || LPAD(CAST(MOD(season + 1, 100) AS varchar), 2, '0')
                END  AS season,
                _ingested_at
            FROM iceberg.bronze.fbref_schedule
        ) raw
        WHERE raw.match_id IS NOT NULL
    )
    WHERE _src_rn = 1
),

fbref_base AS (
    -- FBref spine row (source='fbref', confidence='exact'). Also publishes
    -- (home_canonical_id, away_canonical_id, match_date) so the cascade
    -- blocks can JOIN against this CTE without re-reading bronze.fbref.
    SELECT
        d.match_id                                                     AS canonical_id,
        d.match_id                                                     AS source_id,
        CONCAT(d.home, ' vs ', d.away)                                 AS display_name,
        d.league,
        d.season,
        d.match_date,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id
    FROM derived d
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'fbref'
          AND xt_h.source_id = d.home
          AND xt_h.league    = d.league
          AND xt_h.season    = d.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'fbref'
          AND xt_a.source_id = d.away
          AND xt_a.league    = d.league
          AND xt_a.season    = d.season
    WHERE d.match_id IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
),

ws_resolved AS (
    -- WhoScored: game_id is BIGINT in schedule (DOUBLE in events); dedup by
    -- (source_id, league, season) ordered by _ingested_at DESC before bridging.
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        CONCAT(s.home_team, ' vs ', s.away_team)                       AS display_name
    FROM (
        SELECT
            CAST(game_id AS varchar)                                   AS source_id,
            TRY_CAST(date AS date)                                     AS match_date,
            league,
            CAST(season AS varchar)                                    AS season,
            home_team,
            away_team,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(game_id AS varchar), league, CAST(season AS varchar)
                ORDER BY _ingested_at DESC NULLS LAST,
                         TRY_CAST(date AS date) DESC NULLS LAST,
                         home_team DESC,
                         away_team DESC
            ) AS _src_rn
        FROM iceberg.bronze.whoscored_schedule_current
        WHERE game_id IS NOT NULL
    ) s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'whoscored'
          AND xt_h.source_id = s.home_team
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'whoscored'
          AND xt_a.source_id = s.away_team
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
    WHERE s._src_rn = 1
),

us_resolved AS (
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        CONCAT(s.home_team, ' vs ', s.away_team)                       AS display_name
    FROM (
        SELECT
            CAST(s.game_id AS varchar)                                 AS source_id,
            TRY_CAST(s.date AS date)                                   AS match_date,
            s.league,
            CAST(s.season AS varchar)                                  AS season,
            s.home_team,
            s.away_team,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(s.game_id AS varchar), s.league, CAST(s.season AS varchar)
                ORDER BY s._ingested_at DESC NULLS LAST,
                         TRY_CAST(s.date AS date) DESC NULLS LAST,
                         s.home_team DESC,
                         s.away_team DESC
            ) AS _src_rn
        FROM iceberg.bronze.understat_schedule s
        LEFT JOIN understat_manifest_latest m
          ON m.league = s.league
         AND m.season = CAST(s.season AS varchar)
        WHERE s.game_id IS NOT NULL
          AND s.league IN (
              'ENG-Premier League', 'ESP-La Liga', 'GER-Bundesliga',
              'ITA-Serie A', 'FRA-Ligue 1'
          )
          AND (
              m.league IS NULL
              OR (m.status = 'complete' AND s._batch_id = m.batch_id)
          )
    ) s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'understat'
          AND xt_h.source_id = s.home_team
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'understat'
          AND xt_a.source_id = s.away_team
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
    WHERE s._src_rn = 1
),

ss_resolved AS (
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        CONCAT(s.home_team, ' vs ', s.away_team)                       AS display_name
    FROM (
        SELECT
            CAST(game_id AS varchar)                                   AS source_id,
            -- #840: Bronze auto-passthrough. date is now raw epoch start_timestamp;
            -- derive here (old TIMESTAMP `date` bridged via COALESCE).
            COALESCE(
                TRY_CAST(date AS date),
                CAST(from_unixtime(start_timestamp) AS date)
            )                                                          AS match_date,
            league,
            CAST(season AS varchar)                                    AS season,
            COALESCE(home_team, home_team_name)                        AS home_team,
            COALESCE(away_team, away_team_name)                        AS away_team,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(game_id AS varchar), league, CAST(season AS varchar)
                ORDER BY _ingested_at DESC NULLS LAST,
                         COALESCE(
                             TRY_CAST(date AS date),
                             CAST(from_unixtime(start_timestamp) AS date)
                         ) DESC NULLS LAST,
                         COALESCE(home_team, home_team_name) DESC,
                         COALESCE(away_team, away_team_name) DESC
            ) AS _src_rn
        FROM iceberg.bronze.sofascore_schedule
        WHERE game_id IS NOT NULL
    ) s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'sofascore'
          AND xt_h.source_id = s.home_team
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'sofascore'
          AND xt_a.source_id = s.away_team
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
    WHERE s._src_rn = 1
),

fotmob_league_map (competition_id, league) AS (
    -- #930 cutover: native fotmob tables carry competition_id (BIGINT), not
    -- the legacy `league` string. The reverse map is generated from
    -- configs/fotmob/competitions.json. The INNER JOIN below doubles as the
    -- legacy 14-league scope guard — native bronze covers the full FotMob
    -- catalogue and MUST NOT leak unknown leagues into silver (cutover map §2.1).
    VALUES
        {{ fotmob_league_map_values_sql }}
),

fm_native AS (
    -- FotMob (#930 cutover): native fotmob_matches_current. Deduplicate after
    -- mapping source_season_key → season slug so stage-scoped keys in the same
    -- competition/season collapse to the freshest (source_id, league, season).
    SELECT
        source_id,
        match_date,
        league,
        season,
        home_team,
        away_team
    FROM (
        SELECT
            raw.*,
            ROW_NUMBER() OVER (
                PARTITION BY raw.source_id, raw.league, raw.season
                ORDER BY raw._observed_at DESC NULLS LAST,
                         raw._ingested_at DESC NULLS LAST,
                         raw.match_date DESC NULLS LAST,
                         raw.home_team DESC,
                         raw.away_team DESC
            ) AS _src_rn
        FROM (
            SELECT
                CAST(match_id AS varchar)                      AS source_id,
                TRY_CAST(SUBSTR(utc_time, 1, 10) AS date)      AS match_date,
                league,
                CASE WHEN league IN (
                         'INT-World Cup',
                         'INT-European Championship',
                         'INT-Africa Cup of Nations',
                         'INT-Copa America'
                     )
                     THEN LPAD(CAST(season_year AS varchar), 4, '0')
                     ELSE LPAD(CAST(MOD(season_year, 100) AS varchar), 2, '0')
                          || LPAD(CAST(MOD(season_year + 1, 100) AS varchar), 2, '0')
                END                                            AS season,
                home_team_name                                 AS home_team,
                away_team_name                                 AS away_team,
                _observed_at,
                _ingested_at
            FROM (
                SELECT m.match_id,
                       m.utc_time,
                       m.home_team_name,
                       m.away_team_name,
                       m._observed_at,
                       m._ingested_at,
                       lm.league,
                       TRY_CAST(SUBSTR(m.source_season_key, 1, 4) AS integer) AS season_year
                FROM iceberg.bronze.fotmob_matches_current m
                JOIN fotmob_league_map lm
                  ON lm.competition_id = m.competition_id
            )
            WHERE match_id IS NOT NULL
        ) raw
    )
    WHERE _src_rn = 1
),

fm_resolved AS (
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        CONCAT(s.home_team, ' vs ', s.away_team)                       AS display_name
    FROM fm_native s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'fotmob'
          AND xt_h.source_id = s.home_team
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'fotmob'
          AND xt_a.source_id = s.away_team
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
),

mh_resolved AS (
    -- MatchHistory has NO native match_id. We synthesise a deterministic
    -- 'mh_<xxhash64>' source_id (mirrors fbref's 'fut_' fallback) keyed on
    -- (match_date|home_team|away_team|league|season). Safe date_parse handles
    -- both 'DD/MM/YYYY' and 'DD/MM/YY' without failing on malformed rows.
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        s.display_name
    FROM (
        SELECT
            raw.*,
            ROW_NUMBER() OVER (
                PARTITION BY raw.source_id, raw.league, raw.season
                ORDER BY raw._ingested_at DESC NULLS LAST,
                         raw.display_name DESC
            ) AS _src_rn
        FROM (
            SELECT
                'mh_' || LOWER(TO_HEX(XXHASH64(TO_UTF8(
                    CAST(parsed.parsed_match_date AS varchar)
                    || '|' || COALESCE(LOWER(CAST(parsed.home_team AS varchar)), '')
                    || '|' || COALESCE(LOWER(CAST(parsed.away_team AS varchar)), '')
                    || '|' || parsed.league
                    || '|' || CAST(parsed.season_raw AS varchar)
                ))))                                                   AS source_id,
                parsed.parsed_match_date                               AS match_date,
                parsed.league,
                parsed.season,
                parsed.home_team_str,
                parsed.away_team_str,
                CONCAT(parsed.home_team_str, ' vs ', parsed.away_team_str) AS display_name,
                parsed._ingested_at
            FROM (
                SELECT
                    CASE
                        WHEN REGEXP_LIKE(TRIM(s.match_date), '^\d{1,2}/\d{1,2}/\d{2}$')
                        THEN TRY(CAST(date_parse(TRIM(s.match_date), '%d/%m/%y') AS date))
                        ELSE COALESCE(TRY(CAST(date_parse(TRIM(s.match_date), '%d/%m/%Y') AS date)), TRY(CAST(date_parse(TRIM(s.match_date), '%d/%m/%y') AS date)))
                    END                                                AS parsed_match_date,
                    s.home_team,
                    s.away_team,
                    CAST(s.home_team AS varchar)                       AS home_team_str,
                    CAST(s.away_team AS varchar)                       AS away_team_str,
                    s.league,
                    s.season                                           AS season_raw,
                    CASE WHEN s.league IN (
                             'INT-World Cup',
                             'INT-European Championship',
                             'INT-Africa Cup of Nations',
                             'INT-Copa America'
                         )
                         THEN LPAD(CAST(s.season AS varchar), 4, '0')
                         ELSE LPAD(CAST(MOD(s.season, 100) AS varchar), 2, '0')
                              || LPAD(CAST(MOD(s.season + 1, 100) AS varchar), 2, '0')
                    END                                                AS season,
                    s._ingested_at
                FROM iceberg.bronze.matchhistory_results s
                WHERE s.match_date IS NOT NULL
            ) parsed
            WHERE parsed.parsed_match_date IS NOT NULL
        ) raw
    ) s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'matchhistory'
          AND xt_h.source_id = s.home_team_str
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'matchhistory'
          AND xt_a.source_id = s.away_team_str
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
    WHERE s._src_rn = 1
),

es_resolved AS (
    -- ESPN: NO `date` column in espn_schedule. The match date is prefixed
    -- in the `game` column (format: 'YYYY-MM-DD <Home>-<Away>').
    -- Dedup by (source_id, league, season) ordered by _ingested_at DESC.
    SELECT
        s.source_id,
        s.match_date,
        s.league,
        s.season,
        xt_h.canonical_id                                              AS home_canonical_id,
        xt_a.canonical_id                                              AS away_canonical_id,
        CONCAT(s.home_team, ' vs ', s.away_team)                       AS display_name
    FROM (
        SELECT
            CAST(game_id AS varchar)                                   AS source_id,
            TRY_CAST(SUBSTR(game, 1, 10) AS date)                      AS match_date,
            league,
            CAST(season AS varchar)                                    AS season,
            home_team,
            away_team,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(game_id AS varchar), league, CAST(season AS varchar)
                ORDER BY _ingested_at DESC NULLS LAST,
                         TRY_CAST(SUBSTR(game, 1, 10) AS date) DESC NULLS LAST,
                         home_team DESC,
                         away_team DESC
            ) AS _src_rn
        FROM iceberg.bronze.espn_schedule
        WHERE game_id IS NOT NULL
    ) s
    LEFT JOIN iceberg.silver.xref_team xt_h
           ON xt_h.source    = 'espn'
          AND xt_h.source_id = s.home_team
          AND xt_h.league    = s.league
          AND xt_h.season    = s.season
    LEFT JOIN iceberg.silver.xref_team xt_a
           ON xt_a.source    = 'espn'
          AND xt_a.source_id = s.away_team
          AND xt_a.league    = s.league
          AND xt_a.season    = s.season
    WHERE s._src_rn = 1
),

-- =============================================================================
-- unioned — 7-source cascade, one block per source. Wrapped in a CTE so the
-- final SELECT can enforce the PK (canonical_id, source) invariant: a source
-- whose bronze schedule carries the same physical match under two season
-- labels (e.g. ESPN '2021' = a copy of '1920', #809) would otherwise emit two
-- rows with identical (canonical_id, source). See dedup below.
-- =============================================================================
unioned AS (

-- =============================================================================
-- FBref spine — emits the canonical row per match
-- =============================================================================
SELECT
    canonical_id,
    'fbref'                                AS source,
    source_id,
    display_name,
    league,
    season,
    'exact'                                AS confidence,
    CAST(NULL AS double)                   AS match_score
FROM fbref_base
GROUP BY canonical_id, source_id, display_name, league, season

UNION ALL

-- =============================================================================
-- WhoScored cascade
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, 'ws_' || src.source_id)                  AS canonical_id,
    'whoscored'                                                        AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM ws_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

UNION ALL

-- =============================================================================
-- Understat cascade
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, 'us_' || src.source_id)                  AS canonical_id,
    'understat'                                                        AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM us_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

UNION ALL

-- =============================================================================
-- SofaScore cascade
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, 'ss_' || src.source_id)                  AS canonical_id,
    'sofascore'                                                        AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM ss_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

UNION ALL

-- =============================================================================
-- FotMob cascade
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, 'fm_' || src.source_id)                  AS canonical_id,
    'fotmob'                                                           AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM fm_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

UNION ALL

-- =============================================================================
-- MatchHistory cascade  (synthetic source_id)
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, src.source_id)                           AS canonical_id,
    'matchhistory'                                                     AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM mh_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

UNION ALL

-- =============================================================================
-- ESPN cascade
-- =============================================================================
SELECT
    COALESCE(fb.canonical_id, 'es_' || src.source_id)                  AS canonical_id,
    'espn'                                                             AS source,
    src.source_id,
    src.display_name,
    src.league,
    src.season,
    CASE WHEN fb.canonical_id IS NOT NULL THEN 'date_team_match'
         ELSE 'orphan' END                                             AS confidence,
    CAST(NULL AS double)                                               AS match_score
FROM es_resolved src
LEFT JOIN fbref_base fb
       ON fb.match_date        = src.match_date
      AND fb.home_canonical_id = src.home_canonical_id
      AND fb.away_canonical_id = src.away_canonical_id
      AND fb.league            = src.league
      -- season omitted from JOIN: all sources are slug now (#404), but
      -- date+canonical teams already uniquely identify the match, so keeping
      -- season out of the predicate is behaviour-stable (no fan-out).
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8

),  -- end unioned

-- =============================================================================
-- Two-pass PK dedup (#809 + SGR-P0-04)
-- =============================================================================
-- Guarantee BOTH:
--   1. 1 row per (source, source_id, league, season) — `source_pk_dedup`
--      collapses any multi-spine-row fan-out (e.g. a played match + residual
--      `fut_%` fixture on the same date/teams), preferring bridged over orphan,
--      real FBref hex over `fut_%`, highest match_score, FBref season match,
--      and deterministic canonical_id.
--   2. 1 row per (canonical_id, source) — final SELECT collapses cross-season
--      copies (e.g. ESPN '2021' duplicating '1920') or dual-game_id collisions
--      onto a single deterministic winner while preserving the Pass-1 unique
--      (source, source_id, league, season) invariant.
fbref_season AS (
    -- One season per canonical from the FBref spine. MIN()+GROUP BY guarantees
    -- a single row per canonical so the LEFT JOIN below cannot fan out.
    SELECT canonical_id, MIN(season) AS fb_season
    FROM unioned
    WHERE source = 'fbref'
    GROUP BY canonical_id
),

source_pk_dedup AS (
    SELECT
        canonical_id,
        source,
        source_id,
        display_name,
        league,
        season,
        confidence,
        match_score
    FROM (
        SELECT
            u.*,
            ROW_NUMBER() OVER (
                PARTITION BY u.source, u.source_id, u.league, u.season
                ORDER BY
                    CASE u.confidence
                        WHEN 'exact' THEN 0
                        WHEN 'date_team_match' THEN 1
                        ELSE 2
                    END,
                    CASE WHEN u.canonical_id LIKE 'fut_%' THEN 1 ELSE 0 END,
                    COALESCE(u.match_score, -1.0) DESC,
                    CASE WHEN u.season = fs.fb_season THEN 0 ELSE 1 END,
                    u.canonical_id,
                    u.display_name
            ) AS _src_pk_rn
        FROM unioned u
        LEFT JOIN fbref_season fs ON fs.canonical_id = u.canonical_id
    )
    WHERE _src_pk_rn = 1
)
SELECT
    canonical_id,
    source,
    source_id,
    display_name,
    league,
    season,
    confidence,
    match_score
FROM (
    SELECT
        u.*,
        ROW_NUMBER() OVER (
            PARTITION BY u.canonical_id, u.source
            ORDER BY
                CASE u.confidence
                    WHEN 'exact' THEN 0
                    WHEN 'date_team_match' THEN 1
                    ELSE 2
                END,
                COALESCE(u.match_score, -1.0) DESC,
                CASE WHEN u.season = fs.fb_season THEN 0 ELSE 1 END,
                u.season,
                u.source_id,
                u.league,
                u.display_name
        ) AS _rn
    FROM source_pk_dedup u
    LEFT JOIN fbref_season fs ON fs.canonical_id = u.canonical_id
)
WHERE _rn = 1
