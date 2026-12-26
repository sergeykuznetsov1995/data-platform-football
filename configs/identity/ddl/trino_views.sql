-- Light read-only Trino service views (identity.current_*) and verification views (P4b #2888).
-- Uses {schema_prefix} placeholder: 'iceberg.identity.' in Trino, '' in local DuckDB tests.
-- Strictly zero heavy computation, zero recursion, zero references to legacy xref or gold tables.

CREATE OR REPLACE VIEW {schema_prefix}current_manifest AS
SELECT
    identity_version,
    run_id,
    policy_version,
    algorithm_version,
    created_at
FROM {schema_prefix}identity_manifest
ORDER BY created_at DESC, manifest_id DESC
LIMIT 1;

CREATE OR REPLACE VIEW {schema_prefix}current_entity AS
SELECT
    e.entity_id,
    e.entity_type,
    e.status,
    e.canonical_name,
    e.gender,
    e.age_group,
    e.country_code,
    e.is_provisional,
    e.created_run_id,
    e.created_at,
    e.updated_at,
    m.identity_version
FROM {schema_prefix}entity AS e
LEFT JOIN {schema_prefix}current_manifest AS m
    ON 1 = 1
WHERE e.status IN ('active', 'provisional');

CREATE OR REPLACE VIEW {schema_prefix}current_source_ref AS
WITH ranked AS (
    SELECT
        a.*,
        ROW_NUMBER() OVER (
            PARTITION BY a.source_system, a.source_id_type, a.source_scope, a.source_id
            ORDER BY a.asserted_at DESC, a.assertion_id DESC
        ) AS rn
    FROM {schema_prefix}source_ref_assertion AS a
)
SELECT
    r.source_system,
    r.source_id_type,
    r.source_scope,
    r.source_id,
    r.entity_type,
    COALESCE(rd.current_entity_id, r.entity_id) AS entity_id,
    r.entity_id AS asserted_entity_id,
    r.confidence_tier,
    r.confidence_tier IN ('A', 'B') AS is_strict_visible,
    r.link_method,
    r.calibrated_probability,
    r.decision_id,
    r.assertion_id,
    r.asserted_at,
    r.run_id,
    e.identity_version
FROM ranked AS r
LEFT JOIN {schema_prefix}redirect AS rd
    ON rd.old_entity_id = r.entity_id
INNER JOIN {schema_prefix}current_entity AS e
    ON e.entity_id = COALESCE(rd.current_entity_id, r.entity_id)
WHERE r.rn = 1
  AND r.status = 'active';

CREATE OR REPLACE VIEW {schema_prefix}current_source_ref_strict AS
SELECT *
FROM {schema_prefix}current_source_ref
WHERE is_strict_visible;

CREATE OR REPLACE VIEW {schema_prefix}current_player AS
SELECT
    entity_id,
    status,
    canonical_name,
    gender,
    age_group,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'player';

CREATE OR REPLACE VIEW {schema_prefix}current_club AS
SELECT
    entity_id,
    status,
    canonical_name,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'club';

CREATE OR REPLACE VIEW {schema_prefix}current_team AS
SELECT
    ct.team_entity_id,
    ct.club_entity_id,
    ct.team_kind,
    ct.gender,
    ct.age_group,
    ct.country_code,
    ct.display_name,
    ct.is_provisional,
    ct.confirmed_match_signatures,
    ct.updated_at,
    ce.status,
    ce.identity_version
FROM {schema_prefix}club_team AS ct
INNER JOIN {schema_prefix}current_entity AS ce
    ON ce.entity_id = ct.team_entity_id
   AND ce.entity_type = 'team';

CREATE OR REPLACE VIEW {schema_prefix}current_competition AS
SELECT
    entity_id,
    status,
    canonical_name,
    gender,
    age_group,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'competition';

CREATE OR REPLACE VIEW {schema_prefix}current_season AS
SELECT
    entity_id,
    status,
    canonical_name,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'season';

CREATE OR REPLACE VIEW {schema_prefix}current_season_phase AS
SELECT
    sp.phase_entity_id,
    sp.season_entity_id,
    sp.competition_entity_id,
    sp.canonical_season_key,
    sp.season_format,
    sp.phase_name,
    sp.phase_order,
    sp.start_date,
    sp.end_date,
    sp.parent_phase_entity_id,
    sp.updated_at,
    ce.status,
    ce.identity_version
FROM {schema_prefix}season_phase AS sp
INNER JOIN {schema_prefix}current_entity AS ce
    ON ce.entity_id = sp.phase_entity_id
   AND ce.entity_type = 'season_phase';

CREATE OR REPLACE VIEW {schema_prefix}current_match AS
SELECT
    cm.match_entity_id,
    cm.competition_entity_id,
    cm.season_entity_id,
    cm.phase_entity_id,
    cm.home_team_entity_id,
    cm.away_team_entity_id,
    cm.match_date_utc,
    cm.kickoff_utc,
    cm.home_score_regular,
    cm.away_score_regular,
    cm.home_score_extra_time,
    cm.away_score_extra_time,
    cm.home_score_penalties,
    cm.away_score_penalties,
    cm.match_status,
    cm.is_neutral_venue,
    cm.stratum,
    cm.edge_case_tags_json,
    cm.confidence_tier,
    cm.updated_at,
    ce.status,
    ce.identity_version
FROM {schema_prefix}canonical_match AS cm
INNER JOIN {schema_prefix}current_entity AS ce
    ON ce.entity_id = cm.match_entity_id
   AND ce.entity_type = 'match';

CREATE OR REPLACE VIEW {schema_prefix}current_referee AS
SELECT
    entity_id,
    status,
    canonical_name,
    gender,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'referee';

CREATE OR REPLACE VIEW {schema_prefix}current_manager AS
SELECT
    entity_id,
    status,
    canonical_name,
    gender,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'manager';

CREATE OR REPLACE VIEW {schema_prefix}current_venue AS
SELECT
    entity_id,
    status,
    canonical_name,
    country_code,
    is_provisional,
    created_at,
    updated_at,
    identity_version
FROM {schema_prefix}current_entity
WHERE entity_type = 'venue';

-- Verification view 1: player across all sources (thin read-only projection over current_*).
CREATE OR REPLACE VIEW {schema_prefix}v_player_cross_source AS
WITH refs AS (
    SELECT
        entity_id,
        COUNT(*) AS active_ref_count,
        COUNT(DISTINCT source_system) AS source_count,
        MIN(confidence_tier) AS best_confidence_tier,
        MIN(CASE WHEN source_system = 'sofascore' AND source_id_type = 'player_id' THEN source_id END) AS sofascore_player_id,
        MIN(CASE WHEN source_system = 'fotmob' AND source_id_type = 'player_id' THEN source_id END) AS fotmob_player_id,
        MIN(CASE WHEN source_system = 'whoscored' AND source_id_type = 'player_id' THEN source_id END) AS whoscored_player_id,
        MIN(CASE WHEN source_system = 'espn' AND source_id_type = 'athlete_id' THEN source_id END) AS espn_player_id,
        MIN(CASE WHEN source_system = 'fbref' AND source_id_type = 'player_id' THEN source_id END) AS fbref_player_id,
        MIN(CASE WHEN source_system = 'transfermarkt' AND source_id_type = 'player_id' THEN source_id END) AS transfermarkt_player_id
    FROM {schema_prefix}current_source_ref
    WHERE entity_type = 'player'
    GROUP BY entity_id
)
SELECT
    p.entity_id AS player_entity_id,
    p.canonical_name,
    p.gender,
    p.age_group,
    p.country_code,
    p.is_provisional,
    COALESCE(r.source_count, 0) AS source_count,
    COALESCE(r.active_ref_count, 0) AS active_ref_count,
    r.best_confidence_tier,
    r.sofascore_player_id,
    r.fotmob_player_id,
    r.whoscored_player_id,
    r.espn_player_id,
    r.fbref_player_id,
    r.transfermarkt_player_id,
    p.identity_version
FROM {schema_prefix}current_player AS p
LEFT JOIN refs AS r
    ON r.entity_id = p.entity_id;

-- Verification view 2: match across all sources (thin read-only projection over current_*).
CREATE OR REPLACE VIEW {schema_prefix}v_match_cross_source AS
WITH refs AS (
    SELECT
        entity_id,
        COUNT(*) AS active_ref_count,
        COUNT(DISTINCT source_system) AS source_count,
        MIN(CASE WHEN source_system = 'sofascore' AND source_id_type = 'match_id' THEN source_id END) AS sofascore_match_id,
        MIN(CASE WHEN source_system = 'fotmob' AND source_id_type = 'match_id' THEN source_id END) AS fotmob_match_id,
        MIN(CASE WHEN source_system = 'whoscored' AND source_id_type = 'game_id' THEN source_id END) AS whoscored_match_id,
        MIN(CASE WHEN source_system = 'espn' AND source_id_type = 'event_id' THEN source_id END) AS espn_match_id,
        MIN(CASE WHEN source_system = 'fbref' AND source_id_type = 'match_id' THEN source_id END) AS fbref_match_id
    FROM {schema_prefix}current_source_ref
    WHERE entity_type = 'match'
    GROUP BY entity_id
)
SELECT
    m.match_entity_id,
    m.match_date_utc,
    m.kickoff_utc,
    m.competition_entity_id,
    c.canonical_name AS competition_name,
    m.home_team_entity_id,
    ht.display_name AS home_team_name,
    m.away_team_entity_id,
    awt.display_name AS away_team_name,
    m.home_score_regular,
    m.away_score_regular,
    m.match_status,
    m.stratum,
    m.confidence_tier,
    COALESCE(r.source_count, 0) AS source_count,
    COALESCE(r.active_ref_count, 0) AS active_ref_count,
    r.sofascore_match_id,
    r.fotmob_match_id,
    r.whoscored_match_id,
    r.espn_match_id,
    r.fbref_match_id,
    m.identity_version
FROM {schema_prefix}current_match AS m
LEFT JOIN {schema_prefix}current_competition AS c
    ON c.entity_id = m.competition_entity_id
LEFT JOIN {schema_prefix}current_team AS ht
    ON ht.team_entity_id = m.home_team_entity_id
LEFT JOIN {schema_prefix}current_team AS awt
    ON awt.team_entity_id = m.away_team_entity_id
LEFT JOIN refs AS r
    ON r.entity_id = m.match_entity_id;
