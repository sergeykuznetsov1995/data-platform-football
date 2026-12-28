# ClubElo `/Ranking` fixture — 2026-12-27 (year-end inactive-club pruning)

- **Source:** `iceberg.bronze.clubelo_raw_page`, `_batch_id = 'clubelo-daily-20261228T083007-51844f8c'`, `page = '/Ranking'`, `http_status = 200`.
- **Decoded SHA256:** `7adc1962a237f44d439ace58fd91b73d7b9d9cd087bc9a6dbe90091f2fee2a2c` (`1,168,911` bytes; verified identical across 4 consecutive fetches `00:30`–`12:30 UTC` on 2026-12-28).
- **Parsed metrics:** `rating_date = 2026-12-27`, `page_created_at = 2026-12-27T22:26:26`, `elo_rows = 1581` (`1031` country `65.21%` + `550` regional = `1581/1581` `100.00%` accordion), `1034` linked slugs.
- **Purpose:** Regression fixture for `daily.MIN_COMPLETENESS` (`G1`/`G2`) accommodating year-end pruning of inactive/relegated lower-division clubs (`1733 -> 1581`, `-8.7%` DoD).
