-- =============================================================================
-- Shadow Gold v2: global Transfermarkt transfer events
-- =============================================================================
-- PK: transfer_id (with post-canonicalization dedup on
-- (player_id, transfer_date, event_season, from_team_id, to_team_id)).
-- Upcoming events without transfer_date are retained.
-- This is intentionally shadow-only until the native readiness gate passes.

WITH canonicalized AS (
    SELECT
        t.transfer_id,
        COALESCE(t.canonical_id, 'tm_' || t.player_id)         AS player_id,
        t.transfer_date,
        t.event_season,
        COALESCE(
            NULLIF(t.from_club_id_canonical, ''),
            'tm_' || COALESCE(
                NULLIF(TRIM(t.from_club_id), ''),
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
                NULLIF(TRIM(t.to_club_id), ''),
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
        t._bronze_ingested_at
    FROM iceberg.silver.transfermarkt_transfer_events_v2 t
),

dedup AS (
    SELECT
        canonicalized.*,
        ROW_NUMBER() OVER (
            PARTITION BY
                player_id,
                transfer_date,
                event_season,
                from_team_id,
                to_team_id
            ORDER BY
                _bronze_ingested_at DESC NULLS LAST,
                transfer_id DESC
        ) AS rn
    FROM canonicalized
)

SELECT
    transfer_id,
    player_id,
    transfer_date,
    event_season,
    from_team_id,
    to_team_id,
    from_club_name,
    to_club_name,
    fee_eur,
    market_value_at_transfer_eur,
    is_loan,
    is_upcoming,
    _bronze_ingested_at
FROM dedup
WHERE rn = 1
