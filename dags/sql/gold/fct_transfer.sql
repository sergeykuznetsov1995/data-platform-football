-- =============================================================================
-- Gold: fct_transfer  (player transfers, issue #429)
-- =============================================================================
-- One row per player transfer event on PK (player_id, transfer_date,
-- from_team_id, to_team_id), projected from silver.transfermarkt_transfers
-- with post-canonicalization deduplication so distinct raw club/player aliases
-- that resolve to the same canonical IDs cannot collide on the Gold PK.
--
-- Orphan-ID strategy (design §5.6: «оставляем строки с orphan-ID, не
-- выбрасываем»):
--   player_id    = COALESCE(canonical_id, 'tm_' || player_id)        -- raw TM id
--   from_team_id = COALESCE(from_club_id_canonical, 'tm_' || slug(from_club_name), 'tm_unknown')
--   to_team_id   = COALESCE(to_club_id_canonical,   'tm_' || slug(to_club_name),   'tm_unknown')
--
-- PK:           (player_id, transfer_date, from_team_id, to_team_id)
-- FK:           player_id → dim_player (soft), from/to_team_id → dim_team (soft)
-- Partitioning: NONE  (small table)
-- =============================================================================

WITH canonicalized AS (
    SELECT
        COALESCE(t.canonical_id, 'tm_' || t.player_id)        AS player_id,
        t.transfer_date,
        COALESCE(
            NULLIF(t.from_club_id_canonical, ''),
            'tm_' || COALESCE(
                NULLIF(
                    TRIM(BOTH '_' FROM REGEXP_REPLACE(
                        translate(
                            replace(replace(replace(LOWER(TRIM(t.from_club_name)), 'æ', 'ae'), 'œ', 'oe'), 'ß', 'ss'),
                            'àáâãäåāăąçćčďđèéêëēĕėęěğǵḧîïíīįìłḿñńňôöòóøōŏőŕřśšşťțûüùúūŭůűųẃẍÿýžźż',
                            'aaaaaaaaacccddeeeeeeeeegghiiiiiilmnnnoooooooorrsssttuuuuuuuuuwxyyzzz'
                        ),
                        '[^a-z0-9]+',
                        '_'
                    )),
                    ''
                ),
                'unknown'
            )
        )                                                     AS from_team_id,
        COALESCE(
            NULLIF(t.to_club_id_canonical, ''),
            'tm_' || COALESCE(
                NULLIF(
                    TRIM(BOTH '_' FROM REGEXP_REPLACE(
                        translate(
                            replace(replace(replace(LOWER(TRIM(t.to_club_name)), 'æ', 'ae'), 'œ', 'oe'), 'ß', 'ss'),
                            'àáâãäåāăąçćčďđèéêëēĕėęěğǵḧîïíīįìłḿñńňôöòóøōŏőŕřśšşťțûüùúūŭůűųẃẍÿýžźż',
                            'aaaaaaaaacccddeeeeeeeeegghiiiiiilmnnnoooooooorrsssttuuuuuuuuuwxyyzzz'
                        ),
                        '[^a-z0-9]+',
                        '_'
                    )),
                    ''
                ),
                'unknown'
            )
        )                                                     AS to_team_id,
        t.from_club_name,
        t.to_club_name,
        t.fee_eur,
        t.market_value_eur                                    AS market_value_at_transfer_eur,
        t.is_loan,
        t.is_upcoming,
        t._bronze_ingested_at,
        t.league,
        t.season
    FROM iceberg.silver.transfermarkt_transfers t
),

deduped AS (
    SELECT
        canonicalized.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                player_id,
                transfer_date,
                from_team_id,
                to_team_id
            ORDER BY
                _bronze_ingested_at DESC NULLS LAST,
                season DESC,
                league ASC,
                market_value_at_transfer_eur DESC NULLS LAST,
                fee_eur DESC NULLS LAST
        ) AS rn
    FROM canonicalized
)

SELECT
    player_id,
    transfer_date,
    from_team_id,
    to_team_id,
    from_club_name,
    to_club_name,
    fee_eur,
    market_value_at_transfer_eur,
    is_loan,
    is_upcoming,
    _bronze_ingested_at,
    league,
    season
FROM deduped
WHERE rn = 1
