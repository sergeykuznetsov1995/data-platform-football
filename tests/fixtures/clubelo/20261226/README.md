# /Ranking winter off-season regression, 2026-12-26

`Ranking.html.gz` is the unmodified gzip body already stored by production in
`iceberg.bronze.clubelo_raw_page`, page `/Ranking`, batch
`clubelo-daily-20261227T083008-b6e3d7e5`, fetched `2026-12-27 08:30:11 UTC`
(page rating date: `2026-12-26`, created `2026-12-27 07:03:08`). Retrieved with
a read-only query, without another request to ClubElo.

Decoded body SHA256:
`32d5f0424dec044d984302c59147ae48d62711d028f78b67d3c24ef6004d0846`.
Gzip size: 102,527 bytes; decoded size: 1,273,474 bytes.

Starting `2026-12-26`, as calendar-year leagues (Brazil, Argentina, MLS,
Scandinavia, East Asia, etc.) entered winter off-season, ClubElo moved 433+
off-season clubs from per-country accordion tables (`79 -> 58` country
sections; e.g. `Brazil` `64 -> 4`, `Argentina` `69 -> 6`, `United States`
`58 -> 14`) into the linked regional catch-all accordion sections (`South
America`, `Europe`, `North America`, `Asia`, `World`, `Africa`, `Oceania`).
Country table coverage dropped from `1480/1732` (`85.45%`) to `1047/1732`
(`60.45%`) while total accordion coverage stayed `1732/1732` (`100.0%`) and
country-table linked club pages stayed `1050` (`>= 400`).
