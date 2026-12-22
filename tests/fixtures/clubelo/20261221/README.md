# /Ranking regression, 2026-12-21

`Ranking.html.gz` is the unmodified gzip body already stored by production in
`iceberg.bronze.clubelo_raw_page`, page `/Ranking`, fetched `2026-12-22 08:30:07 UTC`
(page rating date: `2026-12-21`). Retrieved with a read-only query, without another
request to ClubElo.

Decoded body SHA256:
`c5095a230f538f89a852e2e92a028299e051ce6e00eb8b31d11330f2d8dca9ac`.
Gzip size: 103,462 bytes; decoded size: 1,280,317 bytes.

Starting `2026-12-21`, ClubElo removed `Lower` groups and 29 small ungrouped
country sections from the country accordion tables and kept those 252 `eloData`
clubs only in the linked regional catch-all accordion sections (`World`, `Europe`,
`Africa`, `North America`, `Oceania`, `Asia`, `South America`), dropping country
table coverage to `1480/1732` (`85.45%`) while total accordion coverage stays
`1732/1732` (`100.0%`; issue `#2795`).
