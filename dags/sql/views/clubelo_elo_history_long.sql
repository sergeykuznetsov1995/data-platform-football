-- silver.clubelo_elo_history_long — lightweight virtual SQL VIEW for 2000–2026 ClubElo history (#2875).
--
-- Pure SELECT (materialized only as a Trino VIEW, zero physical tables or disk copies).
-- Unifies:
--   1. iceberg.bronze.clubelo_github_elo_archive   (2000-07-01 .. 2025-06-01, api-legacy-mirror)
--   2. iceberg.bronze.clubelo_api_snapshot_archive (2025-07-13 .. 2026-08-31, api-legacy)
--   3. iceberg.silver.clubelo_club_elo_history     (2022-10-07+, web-2026)
--   4. iceberg.silver.clubelo_club_rating_daily    (2026-10-08+, web-2026)
--
-- Invariants:
--   - Natural key: (club_key, rating_date, model_version) — 0 duplicates.
--   - model_version explicitly separates 'api-legacy' and 'web-2026' on the 2022–2026 overlap.
--   - Legacy club names and legacy country codes are resolved to canonical silver.clubelo_club.club_key
--     via curated alias table -> exact country+label -> ASCII-normalized country+label -> legacy fallback.
--   - Per-club scale calibration (elo_web2026_calibrated = elo + AVG(web - legacy)) is computed
--     strictly from exact same-date overlap pairs when overlap_points >= 3; native elo is preserved.
WITH country_map AS (
    SELECT legacy_country, canonical_country
    FROM (
        VALUES
            ('ROM', 'ROU'),
            ('SLK', 'SVK'),
            ('BHZ', 'BIH'),
            ('FAR', 'FRO'),
            ('LAT', 'LVA'),
            ('LIT', 'LTU'),
            ('MAC', 'MKD'),
            ('MNT', 'MNE'),
            ('MOL', 'MDA'),
            ('LIE', 'SUI')
    ) AS t (legacy_country, canonical_country)
),
club_alias_map AS (
    SELECT legacy_country, legacy_club, canonical_club_key
    FROM (
        VALUES
            -- GER
            ('GER', 'Bayern Munich', 'Bayern'),
            ('GER', 'Schalke 04', 'Schalke'),
            ('GER', 'Werder Bremen', 'Werder'),
            ('GER', 'MGladbach', 'Gladbach'),
            ('GER', 'M''gladbach', 'Gladbach'),
            ('GER', 'Ein Frankfurt', 'Frankfurt'),
            ('GER', 'Kaiserslautern', 'Lautern'),
            ('GER', 'FC Koln', 'Koeln'),
            ('GER', 'Nurnberg', 'Nuernberg'),
            ('GER', 'Hansa Rostock', 'Rostock'),
            ('GER', 'Fortuna Dusseldorf', 'Duesseldorf'),
            ('GER', 'Greuther Furth', 'Fuerth'),
            ('GER', 'Holstein Kiel', 'Holstein'),
            ('GER', 'Erzgebirge Aue', 'Aue'),
            ('GER', 'Osnabruck', 'Osnabrueck'),
            ('GER', 'Saarbrucken', 'Saarbruecken'),
            ('GER', 'Preussen Munster', 'Muenster'),
            ('GER', 'Wurzburger Kickers', 'Wuerzburg'),
            ('GER', 'Munich 1860', 'Muenchen60'),

            -- ESP
            ('ESP', 'Ath Madrid', 'atletico'),
            ('ESP', 'Atletico', 'atletico'),
            ('ESP', 'La Coruna', 'Depor'),
            ('ESP', 'Espanol', 'Espanyol'),
            ('ESP', 'Ath Bilbao', 'Bilbao'),
            ('ESP', 'Vallecano', 'RayoVallecano'),
            ('ESP', 'Sp Gijon', 'Gijon'),
            ('ESP', 'Andorra CF', 'fc-andorra'),
            ('ESP', 'Ceuta', 'ad-ceuta-fc'),
            ('ESP', 'Leonesa', 'cultural-leonesa'),
            ('ESP', 'Ibiza', 'ud-ibiza'),
            ('ESP', 'Rayo Majadahonda', 'Majadahonda'),

            -- ENG (includes Welsh clubs playing in English pyramid)
            ('ENG', 'Nottm Forest', 'Forest'),
            ('ENG', 'Nott''m Forest', 'Forest'),
            ('ENG', 'Plymouth Argyle', 'Plymouth'),
            ('ENG', 'Swansea', 'Swansea'),
            ('ENG', 'Cardiff', 'Cardiff'),
            ('ENG', 'Wrexham', 'Wrexham'),

            -- FRA
            ('FRA', 'St Etienne', 'SaintEtienne'),
            ('FRA', 'Pau FC', 'Pau'),
            ('FRA', 'Quevilly Rouen', 'Quevilly'),

            -- ITA
            ('ITA', 'Sudtirol', 'Suedtirol'),
            ('ITA', 'Feralpisalo', 'feralpisalo'),
            ('ITA', 'Virtus Entella', 'Entella'),

            -- NED
            ('NED', 'PSV Eindhoven', 'PSV'),
            ('NED', 'AZ Alkmaar', 'Alkmaar'),
            ('NED', 'NAC Breda', 'Breda'),
            ('NED', 'For Sittard', 'Sittard'),
            ('NED', 'Almere City', 'Almere'),
            ('NED', 'FC Emmen', 'Emmen'),
            ('NED', 'VVV Venlo', 'Venlo'),
            ('NED', 'Graafschap', 'DeGraafschap'),

            -- POR
            ('POR', 'Sp Lisbon', 'Sporting'),
            ('POR', 'Sp Braga', 'Braga'),
            ('POR', 'Est Amadora', 'EstrelaAmadora'),
            ('POR', 'Farense', 'sc-farense'),
            ('POR', 'AVS', 'AVSFutebol'),

            -- BEL
            ('BEL', 'Club Brugge', 'Brugge'),
            ('BEL', 'St. Gilloise', 'StGillis'),
            ('BEL', 'Waregem', 'ZulteWaregem'),
            ('BEL', 'Beerschot VA', 'k-beerschot-va'),
            ('BEL', 'Oud-Heverlee Leuven', 'Leuven'),
            ('BEL', 'RAAL', 'Louviere'),
            ('BEL', 'Beveren', 'sk-beveren'),

            -- AUT / SUI
            ('AUT', 'Salzburg', 'rbsalzburg'),
            ('SUI', 'Servette', 'servette-fc'),

            -- TUR
            ('TUR', 'Bueyueksehir', 'istanbul-basaksehir'),
            ('TUR', 'Buyuksehyr', 'istanbul-basaksehir'),
            ('TUR', 'Gaziantepspor', 'GaziantepFK'),
            ('TUR', 'Kayserispor', 'Kayseri'),
            ('TUR', 'Ad. Demirspor', 'AdanaDemirspor'),
            ('TUR', 'Istanbulspor', 'istanbulspor-as'),
            ('TUR', 'Goztep', 'Goeztepe'),
            ('TUR', 'Karagumruk', 'fatih-karaguemruek'),
            ('TUR', 'Bodrumspor', 'bodrum-fk'),

            -- NOR / SWE / POL
            ('NOR', 'Bodoe Glimt', 'BodoeGlimt'),
            ('NOR', 'KFUM Oslo', 'Kfum'),
            ('SWE', 'Varnamo', 'ifk-vaernamo'),
            ('POL', 'Cracovia', 'ks-cracovia'),

            -- RUS
            ('RUS', 'Akron Togliatti', 'akron-tolyatti'),
            ('RUS', 'Dynamo Makhachkala', 'fk-dinamo-makhachkala'),
            ('RUS', 'Ufa', 'fk-ufa'),
            ('RUS', 'Khabarovsk', 'SKAKhabarovsk'),

            -- ROU
            ('ROU', 'Otelul Galati', 'oelul-galai'),
            ('ROU', 'Viitorul', 'Farul'),
            ('ROU', 'Iasi', 'fc-politehnica-iai'),
            ('ROU', 'Csikszereda', 'fk-csikszereda'),
            ('ROU', 'Metaloglobus', 'metaloglobusbucureşti'),

            -- GRE
            ('GRE', 'Kifisias', 'ae-kifisias'),
            ('GRE', 'Kalithea', 'gs-kallithea'),
            ('GRE', 'Larisa', 'ae-larissa'),

            -- CZE / SVK / CRO
            ('CZE', 'Viktoria Plzen', 'ViktoriaPlzen'),
            ('CZE', 'Tescoma Zlin', 'Zlin'),
            ('SVK', 'Kosice', 'fc-kosice'),
            ('SVK', 'Dunajska', 'fc-dac-1904'),
            ('CRO', 'Varazdin', 'nk-varazdin'),
            ('CRO', 'Vukovar', 'Vukovar91'),

            -- UKR
            ('UKR', 'Olexandriya', 'fk-oleksandriya'),
            ('UKR', 'LNZ', 'Cherkasy'),
            ('UKR', 'Episentr', 'Epitsentr'),
            ('UKR', 'Obolon Kyiv', 'Obolon'),

            -- AZE / LVA / LTU
            ('AZE', 'Nakchivan', 'araz-naxcivan-pfk'),
            ('AZE', 'Sabah', 'sabah-fk'),
            ('AZE', 'Neftchi', 'Neftci'),
            ('LVA', 'RFS', 'fk-rfs'),
            ('LVA', 'Daugavpils', 'bfc-daugavpils'),
            ('LTU', 'Banga', 'banga-gargzdai'),
            ('LTU', 'Hegelmann', 'hegelmann-litauen'),

            -- SRB / ARM / HUN
            ('SRB', 'Novi Pazar', 'fk-novi-pazar'),
            ('SRB', 'Cukaricki', 'fk-cukaricki'),
            ('SRB', 'Zeleznicar Pancevo', 'zeleznicar-pancevo'),
            ('SRB', 'IMT', 'imt-beograd'),
            ('SRB', 'Nis', 'radnicki-nis'),
            ('SRB', 'Ivanjica', 'fk-javor'),
            ('ARM', 'Ararat', 'Ararat-Armenia'),
            ('HUN', 'Kazincbarcika', 'kazincbarcikabsc'),

            -- KOS / ALB / GEO / BUL / EST / FRO / MNE / AND
            ('KOS', 'Ballkani', 'kf-ballkani'),
            ('KOS', 'Prishtine', 'fc-prishtina_2'),
            ('KOS', 'Dukagjini', 'kf-dukagjini'),
            ('KOS', 'Malisheva', 'kf-malisheva'),
            ('ALB', 'Dinamo Tirana', 'fc-dinamo-city'),
            ('ALB', 'Egnatia', 'EgnatiaRrogozhine'),
            ('GEO', 'Saburtalo', 'Iberia 1999'),
            ('GEO', 'FC Spaeri', 'Spaeri'),
            ('BUL', 'Levski Krumovgrad', 'fk-krumovgrad'),
            ('BUL', 'Dobrudzha', 'fk-dobrudzha'),
            ('BUL', 'Hebar', 'hebar-pazardzhik'),
            ('EST', 'FC Infonet', 'LevadiaTallinn'),
            ('FRO', 'Gota', 'vikingur'),
            ('MNE', 'Mornar', 'fk-mornar'),
            ('AND', 'Atletic Club Escaldes', 'atletic-escaldes')
    ) AS t (legacy_country, legacy_club, canonical_club_key)
),
silver_clubs AS (
    SELECT
        club_key,
        slug,
        name,
        manifest_club_name,
        country,
        has_history,
        rating_days_count,
        CASE WHEN has_history THEN 1 ELSE 0 END AS pref_history,
        CASE
            WHEN slug IS NOT NULL
             AND slug NOT LIKE 'lsapi-%'
             AND club_key NOT LIKE '~%'
            THEN 1 ELSE 0
        END AS pref_non_provisional_slug,
        CASE
            WHEN slug IS NOT NULL
             AND SUBSTR(slug, 1, 1) = UPPER(SUBSTR(slug, 1, 1))
             AND SUBSTR(slug, 1, 1) <> LOWER(SUBSTR(slug, 1, 1))
            THEN 1 ELSE 0
        END AS pref_pascal_slug
    FROM iceberg.silver.clubelo_club
    WHERE club_key IS NOT NULL
),
silver_club_labels AS (
    SELECT club_key, country, name AS label, 1 AS label_priority,
           pref_history, pref_non_provisional_slug, pref_pascal_slug, rating_days_count
    FROM silver_clubs
    WHERE name IS NOT NULL AND name <> '' AND country IS NOT NULL
    UNION ALL
    SELECT club_key, country, manifest_club_name AS label, 2 AS label_priority,
           pref_history, pref_non_provisional_slug, pref_pascal_slug, rating_days_count
    FROM silver_clubs
    WHERE manifest_club_name IS NOT NULL AND manifest_club_name <> '' AND country IS NOT NULL
    UNION ALL
    SELECT club_key, country, slug AS label, 3 AS label_priority,
           pref_history, pref_non_provisional_slug, pref_pascal_slug, rating_days_count
    FROM silver_clubs
    WHERE slug IS NOT NULL AND slug <> '' AND country IS NOT NULL
),
silver_exact_lookup AS (
    SELECT country, label, club_key
    FROM (
        SELECT
            country,
            label,
            club_key,
            ROW_NUMBER() OVER (
                PARTITION BY country, label
                ORDER BY
                    pref_history DESC,
                    pref_non_provisional_slug DESC,
                    pref_pascal_slug DESC,
                    rating_days_count DESC,
                    label_priority ASC,
                    club_key ASC
            ) AS rn
        FROM silver_club_labels
    ) t
    WHERE rn = 1
),
silver_norm_lookup AS (
    SELECT country, norm_label, club_key
    FROM (
        SELECT
            country,
            LOWER(REGEXP_REPLACE(label, '[^a-zA-Z0-9]+', '')) AS norm_label,
            club_key,
            ROW_NUMBER() OVER (
                PARTITION BY country, LOWER(REGEXP_REPLACE(label, '[^a-zA-Z0-9]+', ''))
                ORDER BY
                    pref_history DESC,
                    pref_non_provisional_slug DESC,
                    pref_pascal_slug DESC,
                    rating_days_count DESC,
                    label_priority ASC,
                    club_key ASC
            ) AS rn
        FROM silver_club_labels
        WHERE LOWER(REGEXP_REPLACE(label, '[^a-zA-Z0-9]+', '')) <> ''
    ) t
    WHERE rn = 1
),
legacy_raw AS (
    SELECT
        TRY_CAST(rating_date AS DATE) AS rating_date,
        club AS club_name_raw,
        country AS country_raw,
        CAST(elo AS DOUBLE) AS elo,
        CAST(rank AS INTEGER) AS rank,
        CAST(level AS INTEGER) AS level,
        model_version AS source_model_version,
        'bronze.clubelo_api_snapshot_archive' AS source_table,
        1 AS source_priority,
        _batch_id AS _bronze_batch_id,
        _ingested_at AS _bronze_ingested_at
    FROM iceberg.bronze.clubelo_api_snapshot_archive
    WHERE TRY_CAST(rating_date AS DATE) IS NOT NULL
      AND club IS NOT NULL
      AND club <> ''
      AND elo IS NOT NULL

    UNION ALL

    SELECT
        rating_date,
        club AS club_name_raw,
        country AS country_raw,
        CAST(elo AS DOUBLE) AS elo,
        CAST(NULL AS INTEGER) AS rank,
        CAST(NULL AS INTEGER) AS level,
        model_version AS source_model_version,
        'bronze.clubelo_github_elo_archive' AS source_table,
        2 AS source_priority,
        _batch_id AS _bronze_batch_id,
        _ingested_at AS _bronze_ingested_at
    FROM iceberg.bronze.clubelo_github_elo_archive
    WHERE rating_date IS NOT NULL
      AND club IS NOT NULL
      AND club <> ''
      AND elo IS NOT NULL
),
legacy_with_country AS (
    SELECT
        r.*,
        COALESCE(cm.canonical_country, r.country_raw) AS country_norm,
        LOWER(REGEXP_REPLACE(r.club_name_raw, '[^a-zA-Z0-9]+', '')) AS club_norm_ascii
    FROM legacy_raw r
    LEFT JOIN country_map cm
        ON cm.legacy_country = r.country_raw
),
legacy_matched AS (
    SELECT
        r.rating_date,
        r.club_name_raw,
        r.country_raw,
        r.country_norm,
        r.elo,
        r.rank,
        r.level,
        r.source_model_version,
        r.source_table,
        r.source_priority,
        r._bronze_batch_id,
        r._bronze_ingested_at,
        COALESCE(
            am.canonical_club_key,
            ex.club_key,
            nm.club_key
        ) AS candidate_club_key,
        CASE
            WHEN am.canonical_club_key IS NOT NULL THEN 'alias_table'
            WHEN ex.club_key IS NOT NULL THEN 'exact_country'
            WHEN nm.club_key IS NOT NULL THEN 'normalized_country'
            ELSE 'unmapped_legacy'
        END AS candidate_match_method
    FROM legacy_with_country r
    LEFT JOIN club_alias_map am
        ON am.legacy_country = r.country_norm
       AND am.legacy_club = r.club_name_raw
    LEFT JOIN silver_exact_lookup ex
        ON am.canonical_club_key IS NULL
       AND ex.country = r.country_norm
       AND ex.label = r.club_name_raw
    LEFT JOIN silver_norm_lookup nm
        ON am.canonical_club_key IS NULL
       AND ex.club_key IS NULL
       AND nm.country = r.country_norm
       AND nm.norm_label = r.club_norm_ascii
),
legacy_resolved AS (
    SELECT
        COALESCE(
            sc.club_key,
            'legacy:' || COALESCE(m.country_norm, 'UNK') || ':' || m.club_name_raw
        ) AS club_key,
        m.rating_date,
        'api-legacy' AS model_version,
        sc.slug AS club_slug,
        COALESCE(sc.name, m.club_name_raw) AS club_name,
        m.club_name_raw,
        COALESCE(sc.country, m.country_norm) AS country,
        m.country_raw,
        m.elo,
        CAST(NULL AS DOUBLE) AS golo,
        m.rank,
        m.level,
        CAST(NULL AS BOOLEAN) AS is_provisional,
        (sc.club_key IS NOT NULL) AS is_club_mapped,
        CASE
            WHEN sc.club_key IS NOT NULL THEN m.candidate_match_method
            ELSE 'unmapped_legacy'
        END AS club_match_method,
        m.source_table,
        m.source_model_version,
        m.source_priority,
        m._bronze_batch_id,
        m._bronze_ingested_at
    FROM legacy_matched m
    LEFT JOIN silver_clubs sc
        ON sc.club_key = m.candidate_club_key
),
legacy_dedup AS (
    SELECT
        club_key,
        rating_date,
        model_version,
        club_slug,
        club_name,
        club_name_raw,
        country,
        country_raw,
        elo,
        golo,
        rank,
        level,
        is_provisional,
        is_club_mapped,
        club_match_method,
        source_table,
        source_model_version,
        _bronze_batch_id,
        _bronze_ingested_at
    FROM (
        SELECT
            lr.*,
            ROW_NUMBER() OVER (
                PARTITION BY club_key, rating_date
                ORDER BY
                    source_priority ASC,
                    _bronze_ingested_at DESC NULLS LAST,
                    _bronze_batch_id DESC NULLS LAST,
                    club_name_raw ASC
            ) AS rn
        FROM legacy_resolved lr
    ) t
    WHERE rn = 1
),
web_raw AS (
    SELECT
        d.club_key,
        d.rating_date,
        'web-2026' AS model_version,
        d.slug AS club_slug,
        d.name AS club_name,
        d.name AS club_name_raw,
        d.country,
        d.country AS country_raw,
        COALESCE(d.elo_precise, CAST(d.elo AS DOUBLE)) AS elo,
        d.golo,
        d.rank,
        d.level,
        d.is_provisional,
        TRUE AS is_club_mapped,
        'silver_native' AS club_match_method,
        'silver.clubelo_club_rating_daily' AS source_table,
        d.model_version AS source_model_version,
        1 AS source_priority,
        d._bronze_batch_id,
        d._bronze_ingested_at
    FROM iceberg.silver.clubelo_club_rating_daily d
    WHERE d.club_key IS NOT NULL
      AND d.rating_date IS NOT NULL
      AND d.elo IS NOT NULL

    UNION ALL

    SELECT
        COALESCE(sc.club_key, h.slug) AS club_key,
        h.point_date AS rating_date,
        'web-2026' AS model_version,
        COALESCE(sc.slug, h.slug) AS club_slug,
        COALESCE(sc.name, h.slug) AS club_name,
        h.slug AS club_name_raw,
        sc.country,
        sc.country AS country_raw,
        CAST(h.elo AS DOUBLE) AS elo,
        h.golo,
        CAST(NULL AS INTEGER) AS rank,
        CAST(NULL AS INTEGER) AS level,
        CAST(NULL AS BOOLEAN) AS is_provisional,
        (sc.club_key IS NOT NULL) AS is_club_mapped,
        'silver_native' AS club_match_method,
        'silver.clubelo_club_elo_history' AS source_table,
        h.model_version AS source_model_version,
        2 AS source_priority,
        h._bronze_batch_id,
        h._bronze_ingested_at
    FROM iceberg.silver.clubelo_club_elo_history h
    LEFT JOIN silver_clubs sc
        ON sc.club_key = h.slug
    WHERE h.slug IS NOT NULL
      AND h.point_date IS NOT NULL
      AND h.elo IS NOT NULL
),
web_dedup AS (
    SELECT
        club_key,
        rating_date,
        model_version,
        club_slug,
        club_name,
        club_name_raw,
        country,
        country_raw,
        elo,
        golo,
        rank,
        level,
        is_provisional,
        is_club_mapped,
        club_match_method,
        source_table,
        source_model_version,
        _bronze_batch_id,
        _bronze_ingested_at
    FROM (
        SELECT
            wr.*,
            ROW_NUMBER() OVER (
                PARTITION BY club_key, rating_date
                ORDER BY
                    source_priority ASC,
                    _bronze_ingested_at DESC NULLS LAST,
                    _bronze_batch_id DESC NULLS LAST
            ) AS rn
        FROM web_raw wr
    ) t
    WHERE rn = 1
),
calibration_per_club AS (
    SELECT
        l.club_key,
        COUNT(*) AS overlap_points,
        AVG(w.elo - l.elo) AS mean_web_minus_legacy
    FROM legacy_dedup l
    INNER JOIN web_dedup w
        ON w.club_key = l.club_key
       AND w.rating_date = l.rating_date
    WHERE l.is_club_mapped
    GROUP BY l.club_key
)
SELECT
    l.club_key,
    l.rating_date,
    l.model_version,
    l.club_slug,
    l.club_name,
    l.club_name_raw,
    l.country,
    l.country_raw,
    l.elo,
    CASE
        WHEN COALESCE(c.overlap_points, 0) >= 3 THEN l.elo + c.mean_web_minus_legacy
        ELSE CAST(NULL AS DOUBLE)
    END AS elo_web2026_calibrated,
    CASE
        WHEN COALESCE(c.overlap_points, 0) >= 3 THEN c.mean_web_minus_legacy
        ELSE CAST(NULL AS DOUBLE)
    END AS calibration_offset,
    COALESCE(c.overlap_points, CAST(0 AS BIGINT)) AS calibration_overlap_points,
    l.golo,
    l.rank,
    l.level,
    l.is_provisional,
    l.is_club_mapped,
    l.club_match_method,
    l.source_table,
    l.source_model_version,
    l._bronze_batch_id,
    l._bronze_ingested_at
FROM legacy_dedup l
LEFT JOIN calibration_per_club c
    ON c.club_key = l.club_key

UNION ALL

SELECT
    w.club_key,
    w.rating_date,
    w.model_version,
    w.club_slug,
    w.club_name,
    w.club_name_raw,
    w.country,
    w.country_raw,
    w.elo,
    w.elo AS elo_web2026_calibrated,
    CAST(0.0 AS DOUBLE) AS calibration_offset,
    CAST(NULL AS BIGINT) AS calibration_overlap_points,
    w.golo,
    w.rank,
    w.level,
    w.is_provisional,
    w.is_club_mapped,
    w.club_match_method,
    w.source_table,
    w.source_model_version,
    w._bronze_batch_id,
    w._bronze_ingested_at
FROM web_dedup w
