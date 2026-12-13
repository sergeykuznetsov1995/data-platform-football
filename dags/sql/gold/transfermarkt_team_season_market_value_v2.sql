-- Historical as-of season-end team market value for each (team, league, season).
-- Uses deterministic player-team-season assignment + latest MV point on/before
-- edition_end_date, falling back to player_attribute_observations_v2 only when
-- historical MV points are absent.
WITH edition_bounds AS (
    SELECT
        competition_id,
        edition_id,
        COALESCE(
            end_date,
            CASE
                WHEN season_format = 'single_year' THEN TRY_CAST(
                    CONCAT(canonical_season, '-12-31') AS date
                )
                WHEN season_format = 'split_year' THEN TRY_CAST(
                    CONCAT(
                        CASE
                            WHEN TRY_CAST(SUBSTR(canonical_season, 3, 2) AS INTEGER) >= 70
                                THEN '19'
                            ELSE '20'
                        END,
                        SUBSTR(canonical_season, 3, 2),
                        '-06-30'
                    ) AS date
                )
            END
        ) AS edition_end_date
    FROM iceberg.silver.transfermarkt_competition_editions_v2
),

team_xref AS (
    SELECT
        source_id AS club_name,
        league,
        season,
        CASE WHEN COUNT(DISTINCT canonical_id) FILTER (WHERE confidence <> 'orphan') = 1
            THEN MAX(canonical_id) FILTER (WHERE confidence <> 'orphan')
        END AS team_id
    FROM iceberg.silver.xref_team
    WHERE source = 'transfermarkt'
    GROUP BY source_id, league, season
),

assigned AS (
    SELECT
        a.competition_id,
        a.edition_id,
        a.player_id,
        a.club_id,
        a.club_name,
        COALESCE(
            a.team_id,
            x.team_id,
            'tm_' || COALESCE(
                NULLIF(
                    TRIM(BOTH '_' FROM LOWER(REGEXP_REPLACE(a.club_name, '[^a-zA-Z0-9]+', '_'))),
                    ''
                ),
                'unknown'
            )
        ) AS resolved_team_id,
        a.league,
        a.season,
        b.edition_end_date
    FROM iceberg.silver.transfermarkt_player_team_season_assignment_v2 a
    LEFT JOIN edition_bounds b
        ON b.competition_id = a.competition_id
        AND b.edition_id = a.edition_id
    LEFT JOIN team_xref x
        ON x.club_name = a.club_name
        AND x.league = a.league
        AND x.season = a.season
    WHERE a.assignment_status IN ('single_membership', 'latest_transfer')
      AND a.club_name IS NOT NULL
),

as_of_mv AS (
    SELECT competition_id, edition_id, player_id, value_eur
    FROM (
        SELECT
            a.competition_id,
            a.edition_id,
            a.player_id,
            mv.value_eur,
            ROW_NUMBER() OVER (
                PARTITION BY a.competition_id, a.edition_id, a.player_id
                ORDER BY
                    mv.mv_date DESC,
                    mv._bronze_ingested_at DESC,
                    mv._batch_id DESC,
                    mv.source_body_hash DESC
            ) AS rn
        FROM assigned a
        INNER JOIN iceberg.silver.transfermarkt_market_value_points_v2 mv
            ON mv.player_id = a.player_id
        WHERE mv.value_eur IS NOT NULL
          AND mv.mv_date IS NOT NULL
          AND (
              a.edition_end_date IS NULL
              OR mv.mv_date <= a.edition_end_date
          )
    ) ranked
    WHERE rn = 1
),

scoped_attributes AS (
    SELECT competition_id, edition_id, club_id, player_id, market_value_eur
    FROM (
        SELECT
            competition_id,
            edition_id,
            club_id,
            player_id,
            market_value_eur,
            ROW_NUMBER() OVER (
                PARTITION BY competition_id, edition_id, club_id, player_id
                ORDER BY
                    observed_at DESC,
                    _bronze_ingested_at DESC,
                    _batch_id DESC,
                    source_body_hash DESC
            ) AS rn
        FROM iceberg.silver.transfermarkt_player_attribute_observations_v2
    ) ranked
    WHERE rn = 1
),

ambiguous_by_team AS (
    SELECT
        COALESCE(
            x.team_id,
            'tm_' || COALESCE(
                NULLIF(
                    TRIM(BOTH '_' FROM LOWER(REGEXP_REPLACE(sm.club_name, '[^a-zA-Z0-9]+', '_'))),
                    ''
                ),
                'unknown'
            )
        ) AS resolved_team_id,
        amb.league,
        amb.season,
        CAST(COUNT(DISTINCT amb.player_id) AS bigint) AS ambiguous_players_excluded
    FROM iceberg.silver.transfermarkt_player_team_season_assignment_v2 amb
    INNER JOIN iceberg.silver.transfermarkt_squad_memberships_v2 sm
        ON sm.competition_id = amb.competition_id
        AND sm.edition_id = amb.edition_id
        AND sm.player_id = amb.player_id
    LEFT JOIN team_xref x
        ON x.club_name = sm.club_name
        AND x.league = amb.league
        AND x.season = amb.season
    WHERE amb.assignment_status = 'ambiguous'
      AND sm.club_name IS NOT NULL
    GROUP BY
        COALESCE(
            x.team_id,
            'tm_' || COALESCE(
                NULLIF(
                    TRIM(BOTH '_' FROM LOWER(REGEXP_REPLACE(sm.club_name, '[^a-zA-Z0-9]+', '_'))),
                    ''
                ),
                'unknown'
            )
        ),
        amb.league,
        amb.season
),

players AS (
    SELECT
        a.resolved_team_id,
        a.club_name AS assigned_club_name,
        COALESCE(mv.value_eur, obs.market_value_eur) AS effective_market_value_eur,
        a.league,
        a.season
    FROM assigned a
    LEFT JOIN as_of_mv mv
        ON mv.competition_id = a.competition_id
        AND mv.edition_id = a.edition_id
        AND mv.player_id = a.player_id
    LEFT JOIN scoped_attributes obs
        ON obs.competition_id = a.competition_id
        AND obs.edition_id = a.edition_id
        AND obs.club_id = a.club_id
        AND obs.player_id = a.player_id
),

team_rollup AS (
    SELECT
        p.resolved_team_id AS team_id,
        MAX(p.assigned_club_name) AS team_name,
        CAST(SUM(p.effective_market_value_eur) AS bigint) AS squad_market_value_eur,
        COUNT_IF(p.effective_market_value_eur IS NOT NULL) AS valued_players,
        COUNT(*) AS assigned_players,
        p.league,
        p.season
    FROM players p
    GROUP BY p.resolved_team_id, p.league, p.season
)

SELECT
    r.team_id,
    r.team_name,
    r.squad_market_value_eur,
    r.valued_players,
    r.assigned_players,
    COALESCE(amb.ambiguous_players_excluded, CAST(0 AS bigint)) AS ambiguous_players_excluded,
    r.league,
    r.season
FROM team_rollup r
LEFT JOIN ambiguous_by_team amb
    ON amb.resolved_team_id = r.team_id
    AND amb.league = r.league
    AND amb.season = r.season
