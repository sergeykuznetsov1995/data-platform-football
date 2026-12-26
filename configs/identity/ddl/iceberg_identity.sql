-- Canonical DDL for iceberg.identity.* (Epic #2883, P0 #2884)
-- Compatible with DuckDB local execution and Iceberg/Trino schema mapping.
-- Defines 14 tables + 1 active projection view (source_ref_current).
--
-- Hard invariants:
--   1. Entity IDs are opaque immutable ULIDs with type prefix (cmp_, clb_, tem_, sea_,
--      phs_, mch_, plr_, ref_, mgr_, ven_). Never derived from names or external IDs.
--   2. source_ref_assertion, decision_log, manual_override, change_feed, and
--      identity_manifest are append-only.
--   3. manual_override is append-only; review_item tracks queue status (open -> resolved_*)
--      with immutable resolutions recorded in decision_log and never overwritten on rebuild.
--   4. External registries (ref_reep_bridge) are evidence only, never canonical IDs.

CREATE TABLE IF NOT EXISTS entity (
    entity_id VARCHAR NOT NULL,
    entity_type VARCHAR NOT NULL,
    status VARCHAR NOT NULL, -- provisional | active | merged | split | retired
    merged_into_id VARCHAR,
    canonical_name VARCHAR,
    gender VARCHAR,
    age_group VARCHAR,
    country_code VARCHAR,
    is_provisional BOOLEAN NOT NULL DEFAULT FALSE,
    created_run_id VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS source_ref_assertion (
    assertion_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL,
    source_id_type VARCHAR NOT NULL,
    source_scope VARCHAR NOT NULL,
    source_id VARCHAR NOT NULL,
    entity_id VARCHAR NOT NULL,
    entity_type VARCHAR NOT NULL,
    status VARCHAR NOT NULL, -- active | stale | superseded | retracted
    confidence_tier VARCHAR NOT NULL, -- A | B | C | D
    link_method VARCHAR NOT NULL,
    calibrated_probability DOUBLE,
    decision_id VARCHAR NOT NULL,
    supersedes_assertion_id VARCHAR,
    asserted_at TIMESTAMP NOT NULL,
    run_id VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS redirect (
    old_entity_id VARCHAR NOT NULL,
    current_entity_id VARCHAR NOT NULL,
    entity_type VARCHAR NOT NULL,
    reason VARCHAR NOT NULL,
    decision_id VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS decision_log (
    decision_id VARCHAR NOT NULL,
    action VARCHAR NOT NULL, -- create_entity | add_xref | reactivate_xref | mark_stale | merge | split | reject | override
    entity_type VARCHAR NOT NULL,
    subject_entity_id VARCHAR,
    target_entity_id VARCHAR,
    source_system VARCHAR,
    source_id_type VARCHAR,
    source_scope VARCHAR,
    source_id VARCHAR,
    confidence_tier VARCHAR,
    reason_code VARCHAR NOT NULL,
    details_json VARCHAR,
    policy_version VARCHAR NOT NULL,
    algorithm_version VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    actor VARCHAR NOT NULL,
    decided_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS manual_override (
    override_id VARCHAR NOT NULL,
    action VARCHAR NOT NULL, -- link | unlink | force_split | promote_provisional
    entity_type VARCHAR NOT NULL,
    source_system VARCHAR,
    source_id_type VARCHAR,
    source_scope VARCHAR,
    source_id VARCHAR,
    target_entity_id VARCHAR,
    secondary_entity_id VARCHAR,
    reason VARCHAR NOT NULL,
    reviewer VARCHAR NOT NULL,
    evidence_ref VARCHAR,
    decision_id VARCHAR NOT NULL,
    supersedes_override_id VARCHAR,
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS candidate_pair (
    candidate_pair_id VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    entity_type VARCHAR NOT NULL,
    stratum VARCHAR,
    left_source_system VARCHAR NOT NULL,
    left_source_id_type VARCHAR NOT NULL,
    left_source_scope VARCHAR NOT NULL,
    left_source_id VARCHAR NOT NULL,
    right_source_system VARCHAR NOT NULL,
    right_source_id_type VARCHAR NOT NULL,
    right_source_scope VARCHAR NOT NULL,
    right_source_id VARCHAR NOT NULL,
    raw_score DOUBLE,
    calibrated_probability DOUBLE,
    margin_vs_second DOUBLE,
    confidence_tier VARCHAR NOT NULL, -- A | B | C | D
    veto_code VARCHAR,
    decision_status VARCHAR NOT NULL, -- accepted | rejected | queued
    features_json VARCHAR,
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS evidence (
    evidence_id VARCHAR NOT NULL,
    candidate_pair_id VARCHAR NOT NULL,
    evidence_source VARCHAR NOT NULL, -- lineup_hungarian | match_signature | tm_dob_squad | reep_v1 | splink | manual
    evidence_type VARCHAR NOT NULL,
    weight DOUBLE,
    supports_link BOOLEAN NOT NULL,
    source_release_id VARCHAR,
    payload_json VARCHAR,
    recorded_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS review_item (
    review_item_id VARCHAR NOT NULL,
    queue VARCHAR NOT NULL, -- competition | club_team | match | player | clubelo | referee | manager | venue
    entity_type VARCHAR NOT NULL,
    stratum VARCHAR,
    reason_code VARCHAR NOT NULL,
    priority INTEGER NOT NULL,
    status VARCHAR NOT NULL, -- open | resolved_link | resolved_unlink | resolved_split | dismissed
    left_ref VARCHAR,
    right_ref VARCHAR,
    candidate_pair_id VARCHAR,
    details_json VARCHAR,
    resolution_decision_id VARCHAR,
    reviewer VARCHAR,
    resolution_note VARCHAR,
    created_at TIMESTAMP NOT NULL,
    resolved_at TIMESTAMP,
    run_id VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS change_feed (
    event_id VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    event_type VARCHAR NOT NULL, -- merge | split | redirect_collapse | status_change | override_applied
    entity_type VARCHAR NOT NULL,
    old_entity_id VARCHAR,
    new_entity_id VARCHAR,
    decision_id VARCHAR NOT NULL,
    payload_json VARCHAR,
    emitted_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS identity_manifest (
    manifest_id VARCHAR NOT NULL,
    identity_version VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    table_role VARCHAR NOT NULL, -- input_silver | output_identity | raw_reep
    snapshot_id VARCHAR,
    row_count BIGINT NOT NULL,
    key_hash VARCHAR NOT NULL,
    parquet_path VARCHAR,
    policy_version VARCHAR NOT NULL,
    algorithm_version VARCHAR NOT NULL,
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS canonical_match (
    match_entity_id VARCHAR NOT NULL,
    competition_entity_id VARCHAR,
    season_entity_id VARCHAR,
    phase_entity_id VARCHAR,
    home_team_entity_id VARCHAR,
    away_team_entity_id VARCHAR,
    match_date_utc DATE NOT NULL,
    kickoff_utc TIMESTAMP,
    home_score_regular INTEGER,
    away_score_regular INTEGER,
    home_score_extra_time INTEGER,
    away_score_extra_time INTEGER,
    home_score_penalties INTEGER,
    away_score_penalties INTEGER,
    match_status VARCHAR, -- completed | postponed | abandoned | forfeit | scheduled | unknown
    is_neutral_venue BOOLEAN NOT NULL DEFAULT FALSE,
    stratum VARCHAR,
    edge_case_tags_json VARCHAR,
    confidence_tier VARCHAR NOT NULL,
    created_run_id VARCHAR NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS club_team (
    team_entity_id VARCHAR NOT NULL,
    club_entity_id VARCHAR,
    team_kind VARCHAR NOT NULL, -- first | reserve | u23 | u21 | u19 | u17 | youth | women | national
    gender VARCHAR NOT NULL, -- male | female | unknown
    age_group VARCHAR NOT NULL, -- senior | u23 | u21 | u19 | u17 | youth | reserve | unknown
    country_code VARCHAR,
    display_name VARCHAR NOT NULL,
    is_provisional BOOLEAN NOT NULL DEFAULT FALSE,
    confirmed_match_signatures INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS season_phase (
    phase_entity_id VARCHAR NOT NULL,
    season_entity_id VARCHAR NOT NULL,
    competition_entity_id VARCHAR NOT NULL,
    canonical_season_key VARCHAR NOT NULL,
    season_format VARCHAR NOT NULL, -- split_year | calendar_year
    phase_name VARCHAR NOT NULL, -- full | Apertura | Clausura | ...
    phase_order INTEGER,
    start_date DATE,
    end_date DATE,
    parent_phase_entity_id VARCHAR,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS ref_reep_bridge (
    release_id VARCHAR NOT NULL,
    reep_id VARCHAR NOT NULL,
    provider VARCHAR NOT NULL,
    namespace VARCHAR NOT NULL,
    external_id VARCHAR NOT NULL,
    entity_type VARCHAR NOT NULL,
    canonical_name VARCHAR,
    gender VARCHAR,
    country VARCHAR,
    raw_sha256 VARCHAR NOT NULL,
    loaded_at TIMESTAMP NOT NULL
);

-- Active projection: 1 external composite key -> 1 current live entity_id after redirect resolution.
-- Only status = 'active' rows appear here; stale, superseded, and retracted assertions stay in history.
CREATE OR REPLACE VIEW source_ref_current AS
WITH ranked AS (
    SELECT
        a.*,
        ROW_NUMBER() OVER (
            PARTITION BY a.source_system, a.source_id_type, a.source_scope, a.source_id
            ORDER BY a.asserted_at DESC, a.assertion_id DESC
        ) AS rn
    FROM source_ref_assertion AS a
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
    r.link_method,
    r.calibrated_probability,
    r.decision_id,
    r.assertion_id,
    r.asserted_at,
    r.run_id
FROM ranked AS r
LEFT JOIN redirect AS rd
    ON rd.old_entity_id = r.entity_id
WHERE r.rn = 1
  AND r.status = 'active';
