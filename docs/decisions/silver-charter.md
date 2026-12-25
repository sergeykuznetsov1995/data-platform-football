# Silver Layer Charter

> Status: **active** · Created 2026-06-07 · Owner: data-platform
> Scope: `iceberg.silver.*` (46 tables, 9 sources + xref subsystem)
> Companion checker: `scripts/audit_silver_charter.py` · [Cheat-sheet](../../dags/sql/silver/README.md)

This is the **normative contract** for what belongs in the Silver layer. It does not
re-document the footguns in the [SQL guide](../../dags/sql/silver/README.md) (xref `(league, season)`
predicate, `replace_partitions`, double-cast IDs, hash-PK tiebreaker) — those still apply.
The guide and [AGENTS.md](../../AGENTS.md) carry the portable project instructions.
This charter defines **the Silver/Gold boundary**.

---

## 1. Purpose & Scope

Silver is the **clean, conformed, source-faithful** layer. One Bronze fact → one Silver
fact, typed and deduplicated, with stable identity attached where cheap. Silver is **not**
where analysis happens.

- **Audience:** Gold builders. ML features (`feat_*`) and BI marts (`mart_*`, `fct_*`)
  consume Silver — they are not built here.
- **Mental model:** if a human analyst would call the output "a derived metric" or "a
  feature", it is Gold. If they would call it "the same data, just clean", it is Silver.
- **Grain rule (the load-bearing one):** a Silver table **keeps the grain of its Bronze
  source**. Changing grain upward (match → season) is a Gold fact, by definition.

> Reality check (2026-06-07 audit): several live tables violate this. They are **not**
> rewritten yet — see §7 Violators Register. This charter defines the target; the register
> tracks the gap.

---

## 2. The Charter — Allowed / Forbidden

### Allowed in Silver

| Operation | Example |
|---|---|
| Type conform | `TRY_CAST(min AS INTEGER) AS minutes`; double-cast numeric IDs `CAST(CAST(x AS BIGINT) AS varchar)`; `TRY_CAST(date ...)` |
| Season normalize | Bronze BIGINT `2024` → Silver varchar slug `'2425'` |
| Deduplicate | canonical `ROW_NUMBER()` window (see §4) |
| Column rename | `gls → goals`, `min → minutes` (to project naming standard) |
| xref enrichment | add `*_id_canonical` via JOIN on `silver.xref_*` **with `(league, season)` predicate** |
| Wide single-source conform | JOIN several Bronze tables of **one source** into one wide row of **the same entity & grain** (e.g. `fbref_player_season_profile` = 4 FBref stat tables → one player×season row) |
| Vocabulary normalization | `whoscored_events_spadl` — map raw events → SPADL actions, grain 1:1 |
| Within-row rate | `accurate_passes_pct = 100.0 * accurate / total` computed **inside a single Bronze row** |

### Forbidden in Silver (→ belongs in Gold)

| Anti-pattern | Why it's Gold | Live example |
|---|---|---|
| **Grain rollup** | `SUM/AVG/COUNT ... GROUP BY` that turns match-grain into season-grain is a fact aggregation | `whoscored_player_season_aggregate` (the 4 `*_team_season` rollups migrated to Gold — #370) |
| **Cross-entity / cross-source business JOIN** | assembling an analytical row from ≥2 different sources/entities (xref excepted) is fact assembly | (resolved: was `sofascore_team_match`; now COMPLIANT — #367) |
| **PIVOT + join + rollup as a mart** | building a presentation table, not conforming one entity | (resolved: was `sofascore_team_match`; now COMPLIANT — #367) |
| **ML features / cross-row derivations** | rolling form, rest-days, ELO-derived, ratios between matches | (none in Silver — keep it that way) |
| **Population-changing business filters** | `WHERE has_stats_json` that changes counters is fact semantics, not conform | see `fotmob_team_season` incomplete-season caveat |

### The thin line (state it explicitly)

A rate computed **within one row** is conform (allowed). The **same** rate as `AVG` over
many rows is a derivation (forbidden). `100*acc/total` on a match-row = OK;
`ROUND(AVG(possession_pct))` over a season = Gold.

---

## 3. Grain & Naming Standard

- **Table name:** `{source}_{entity}_{grain}`, `grain ∈ {match, season, profile, events, history}`.
- **Known suffix drift** (`_season` vs `_season_profile` vs `_season_aggregate`): flagged by
  the checker (R5, WARN). **Not mass-renamed** — renaming is a breaking change for Gold
  consumers; do it per-table behind an issue, not in bulk.
- **xref tables** (`xref_{player,team,match,manager,referee}`) are an identity class, exempt
  from the `{source}_` prefix.

---

## 4. Mandatory Schema Contract

Every Silver table MUST have:

> Sources with a declared core schema (§8; registered: FotMob, ClubElo, ESPN, FBref, SofaScore, Transfermarkt, WhoScored) replace the partition/
> season/key-naming rules below with §8. Everything else in this section applies to them unchanged.

- **Partition keys** (last in SELECT): `league` (varchar), `season` (varchar slug `'2425'`).
  Partitioning `ARRAY['league','season']` is applied by `run_silver_transform` — do **not**
  write it in SQL.
  - **No exceptions (#404).** `season` is the slug everywhere. Year-start bronze sources
    (FBref / FotMob / MatchHistory) are converted to slug **once in Silver** (`LPAD(MOD…)`),
    so every Silver table — and every Gold JOIN — uses the slug directly (`season = season`).
    Checker rule **S2 is a hard ERROR** for any non-varchar `season`.
- **Lineage:** `_bronze_ingested_at` (alias of Bronze `_ingested_at`). `_silver_created_at`
  is added automatically by `run_silver_transform` — do **not** write it in SQL.
- **Natural key** columns first, under an `-- Identity` header.
- **Pure SELECT:** no `CREATE TABLE` / `INSERT` in the SQL file (DDL is the runner's job).
  Exception: the Python-materialized `xref_player` resolver.

### Dedup canon

```sql
ROW_NUMBER() OVER (PARTITION BY <natural_key> ORDER BY _ingested_at DESC) AS rn
... WHERE rn = 1
```

The post-dedup PK must equal `<natural_key>` and be covered by `CHECK.no_duplicates`
in `_build_silver_checks()` (`dags/utils/silver_tasks.py`).

### Key naming

- Resolved canonical id → **`{entity}_id_canonical`** (`player_id_canonical`, `team_id_canonical`).
- Raw passthrough id → **`{entity}_id_raw`** (precedent: `whoscored_events_spadl`).
- Bare `*_id` is ambiguous (raw or canonical?) → checker S3 warns.
- Reserved-word / digit-leading column names → double-quoted (`"int"`, `"off"`, `"2crdy"`).

---

## 5. xref Enrichment Rules

- xref JOINs are the **only** sanctioned cross-table reference in Silver.
- Every JOIN on `silver.xref_*` MUST carry `AND xref.league = e.league AND xref.season =
  e.season` (1.5–4× row fan-out without it). Checker R3 = ERROR.
- Storing the **raw** source id and deferring resolution to Gold is **also valid** — many
  clean tables do this. The charter allows both; it only mandates the `(league, season)`
  predicate when xref *is* used.

---

## 6. Audit & Compliance

The checker `scripts/audit_silver_charter.py` runs two layers:

- **Layer A (static, no Trino):** regex over `dags/sql/silver/*.sql[.j2]`.
  - `R1 ROLLUP` (ERROR) — `GROUP BY` + aggregates that change grain **upward** (season from
    match). Same-grain aggregation (player→team within a match) and PIVOT-CTEs are **not**
    flagged.
  - `R2 SILVER_ON_SILVER` (WARN) — `FROM iceberg.silver.` where the source is not `xref_*`
    and not a same-entity sibling.
  - `R3 XREF_PREDICATE` (ERROR) — `xref_*` JOIN missing `(league AND season)`.
  - `R4 CROSS_SOURCE_JOIN` (WARN) — ≥2 distinct `{source}_` prefixes in FROM/JOIN (xref excepted).
  - `R5 NAMING` (WARN) — file name not matching `{source}_{entity}_{grain}`.
  - `R6 NO_DDL` (ERROR) — file contains `CREATE TABLE`/`INSERT`.
  - `R7 CORE_SCHEMA` (ERROR) — file of a §8 source not declared in its core schema.
- **Layer B (schema, Trino `DESCRIBE`):** presence of `_silver_created_at` / `league` /
  `season`; `season` is varchar not bigint; bare `*_id` naming drift.
  §8 core-schema tables: `S4` columns/types vs the schema instead (§8).

**Verdicts:** `COMPLIANT` · `EXCEPTION` (rule-violating but sanctioned in §7, stays) ·
`VIOLATOR` (issue filed for Gold migration, not done yet).

Report format: `docs/silver_charter_audit_{YYYY-MM-DD}.md` (same markdown shape as the
bronze audit), with a per-table classifier table.

---

## 7. Violators Register

Snapshot from the 2026-06-07 audit. `EXCEPTION` = stays for now (feeds a live Gold block,
rewriting risks regression); `VIOLATOR` = issue filed, migrate to Gold later. **Nothing
here is rewritten in this pass** — this charter + checker land first.

| Table | Verdict | Rules | Rationale / Action |
|---|---|---|---|
| ~~`fotmob_team_season`~~ | MIGRATED | — | #370 team-wave: rollup moved to `gold.fotmob_team_season`, silver SQL deleted. |
| ~~`understat_team_season`~~ | MIGRATED | — | #370 team-wave: moved to `gold.understat_team_season`. |
| ~~`whoscored_team_season`~~ | MIGRATED | — | #370 team-wave: moved to `gold.whoscored_team_season`. |
| ~~`sofascore_team_season`~~ | MIGRATED | — | #370 team-wave: moved to `gold.sofascore_team_season`. |
| `fbref_team_season_profile` | COMPLIANT | — | #370: season-from-season conform (reads season-grain `bronze.fbref_team_*` + intra-season GK agg), NOT a match→season rollup. R1 detector refined to require a match/event source. |
| ~~`whoscored_player_season_aggregate`~~ | RETIRED | — | #2854: retired atomically with WhoScored Charter §8 core schema registration (epic #2853). |
| `fotmob_player_season_profile` | EXCEPTION | — | PIVOT of season-grain Bronze; no longer trips R1 after the #370 detector refinement. Removed from registry in #370 PR2. |
| ~~`match_cards`~~ | MIGRATED | — | #382: cross-source assembly folded into `gold.fct_card` (reads bronze+xref directly); silver SQL deleted. |
| ~~`match_substitutions`~~ | MIGRATED | — | #382: cross-source assembly folded into `gold.fct_substitution` (reads bronze+xref directly); silver SQL deleted. |
| ~~`whoscored_team_match`~~ | RETIRED | — | #2854: retired atomically with WhoScored Charter §8 core schema registration (epic #2853). |

> #370 team-wave (DONE): the 4 `*_team_season` rollups moved to `gold.*_team_season`
> (built by `dag_transform_fbref_gold`, Stage 1.5) and `fbref_team_season_profile` was
> reclassified COMPLIANT. The 2 player-side tables migrate in #370 PR2.
> #382 (DONE): the 2 cross-source EXCEPTION facts (`match_cards`, `match_substitutions`) were
> folded into `gold.fct_card` / `gold.fct_substitution` — the assembly (FBref+WhoScored union,
> bridge, FBref-priority dedup) now lives in the Gold SQL reading bronze+xref directly, and the
> silver SQL was deleted.
> `sofifa_player_profile_empty` — RESOLVED (#369): not a standalone table, it is the empty
> fallback for `silver.sofifa_player_profile` (issue #180; spine `xref_player WHERE 1=0`,
> active + tested). Fallback `*_empty.sql` files are now excluded from the checker scan, so
> the phantom "dead stub" no longer surfaces.

### ~~Sanctioned year-start `season`~~ — RETIRED (#404)

The 13 tables that used to store `season` as year-start are now slug ('2425') like every
other table. The year-start→slug conversion moved from the Gold boundary **into Silver**
(one `LPAD(MOD…)` per table), every Gold JOIN became a direct `season = season`, the
`SEASON_YEAR_START_OK` allowlist was removed, and S2 is now a hard ERROR for any non-varchar
`season`. xref_team/xref_match/xref_manager/xref_referee also emit slug for their FBref /
FotMob / MatchHistory branches.

> `sofascore_player_season_aggregate` was initially suspected a rollup but is **COMPLIANT**:
> its source `bronze.sofascore_player_season_stats` is already season-grain (SofaScore serves
> season stats directly), so the table is conform + xref enrichment, not an aggregation.

> Note: Gold **already** has a gold-on-gold tier doing its own rollups (see `dags/utils/gold_tasks.py`).
> Migrating these is removing duplicated logic, not adding new — which is also why it is *not*
> done casually: the live `fct_*` tables depend on current shapes.

---

## 8. Source core schemas (amendment, #2016)

A source may declare its Silver core table-by-table in `configs/medallion/<source>_silver/core_schema.yaml`
(registered in `CORE_SCHEMAS` of the checker). For such a source — and **only** for the tables its
schema declares — the rules below replace the §4 partition/season/key-naming rules. Every other
source keeps §4 unchanged. Registered: **FotMob** (#2016, owner decisions 2026-10-31,
`docs/legacy-root/FOTMOB-SILVER-GRILL-2026-10-31.md`, epic #1677), **ClubElo** (#2041, owner
decisions 2026-10-31, `docs/legacy-root/CLUBELO-SILVER-GRILL-2026-10-31.md`, epic #2040),
**ESPN** (#2703, owner decisions 2026-12-18, `configs/medallion/espn_silver/README.md`, epic #2702),
**FBref** (#2713, owner decisions 2026-12-18, `configs/medallion/fbref_silver/README.md`, epic #2712),
**SofaScore** (#2827, owner decisions 2026-12-24, `configs/medallion/sofascore_silver/README.md`, epic #2826),
**Transfermarkt** (#2848, owner decisions 2026-12-25, `configs/medallion/transfermarkt_silver/README.md`, epic #2847),
and **WhoScored** (#2854, owner decisions 2026-12-25, `configs/medallion/whoscored_silver/README.md`, epic #2853).

1. **Source context instead of the `(league, season)` slug.** Context-scoped tables are keyed and
   partitioned by the schema's `context_columns` — the source's own competition and season keys.
   No `league` / `season` column; the slug is derived where the source meets other sources (Gold /
   xref). *FotMob:* `(competition_id BIGINT, source_season_key VARCHAR)` — the exact FotMob season
   string (`'2026 - Apertura'`). Split seasons: a match is stored **once**, under the most precise
   key; the parent key lives in `fotmob_competition_seasons.parent_season_key`. Standings and
   leaderboards stay under the key FotMob served them with. *ESPN:* `(competition_slug VARCHAR,
   season_year INTEGER)` — 1:1 with native Bronze partitions of `espn-live` (enabling dirty-partition
   incremental rebuilds without A/B slots under the `src_espn` Trino budget), with `season_slug`
   (`'2526'` vs `'2026'`) derived on `espn_matches` from edition dates (fallback on partition
   `kickoff` / `season_year`).
2. **Global tables** (`scope: global`) are unpartitioned and carry no context columns: profiles
   (e.g. `fotmob_players`, `fotmob_teams`, careers, market values, squads, transfers). Reference
   lists keyed by the context itself (`fotmob_competitions`, `fotmob_competition_seasons`,
   `fotmob_competition_season_history`) are global too and say so with `context_as_key: true`.
3. **Raw remainder columns `*_json` are allowed** (VARCHAR holding JSON): sections or array
   elements the core does not decompose stay in the table they belong to, so no source field is
   lost. New typed tables/columns are added on analyst request through the core schema.
4. **Ids are source ids.** Without xref enrichment in this layer, bare `*_id` columns mean the
   source id (S3 not applied). *FotMob:* an unusable player id (0 / missing) becomes NULL with
   `opta_id` + `local_player_key` alongside; the row is kept.
5. **Optional-field conform failures** → NULL in the column plus `{column, raw, reason}` in the
   row's `_conform_issues_json` (FotMob owner decision 2026-10-09 #2).
6. **Seasonless / leagueless sources** (ClubElo, #2041). A source with no competition keys of its
   own registers with `context_columns: []` — every table `scope: global`, unpartitioned, no
   `league` / `season` columns. This is §8 proper, not a §7 EXCEPTION: fake NULL `league`/`season`
   would assert a dimension the source does not have (every Gold JOIN would have to filter it back
   out), so §8-with-empty-context was chosen over the §7 exception route. The slug is derived where
   the source meets others (Gold / xref). *ClubElo invariants:* global club ratings keyed by
   `rating_date` and `club_key` (`slug`, or `~CC:Name` for unlinked provisional clubs — `slug` is
   not identity); `model_version` is a declared column of every table (R-17 — `web-2026` values
   are never glued to the `api-legacy` archive); no `_conform_issues_json` (the one conformed
   field, `elo_delta_1d`, keeps its `*_raw` twin); history rows are read only fenced by the
   manifest (`status='done'` on `(slug, _batch_id)`); match tables carry a per-column `timing`
   legend (identity / pre_match / post_match / metadata) for ML anti-leakage.
7. **Native match-core with parent fencing and EAV deep stats** (ESPN, #2703 / epic #2702). Seven
   `scope: context` tables over the 5 native `espn-live` Bronze tables (zero legacy `soccerdata`
   exceptions — old `espn_lineup` / `espn_matchsheet` were retired in #2708): `espn_matches` keeps
   all Bronze rows 1:1 without business filters (`is_duplicate_edition`, `has_*` flags); Summary
   children (`espn_match_teams`, `espn_match_lineups`, `espn_match_events`) are fenced by a stored
   parent row in `bronze.espn_match`; Deep Core tables (`espn_match_plays`,
   `espn_match_team_deep_stats` EAV, `espn_match_player_deep_stats` EAV) are fenced by
   `deep_state = 'completed'` (plus both team envelopes' `players_state = 'completed'` for player
   deep stats), preserving the `has_xg` mask (`NULL` vs real `0.0`); `TRY_CAST` columns keep
   `*_raw` / JSON twins (no `_conform_issues_json`), all 5 `0..1` team shares are scaled `× 100.0`
   onto the `0..100` percentage scale, and every column across all 7 tables carries `timing`
   (`identity | pre_match | post_match | metadata`).
8. **Hybrid context/slug core (FBref, #2713).** FBref registers with `context_columns:
   [source_competition_id, source_season_id]` (`VARCHAR`), source-gen only, and emits `league` +
   `season` (`VARCHAR` slug `'2526'`/`'2025'`) alongside for downstream xref/Gold compatibility.
   Match tables and `fbref_schedule` partition coarsely by `[season]` (dirty-partition rebuild via
   stage + completeness guard); reference, `#1330`, and season-stat tables stay unpartitioned
   (`CREATE OR REPLACE` on watermark/SQL-hash change). All-VARCHAR fields use `TRY_CAST` + `*_raw`
   twins without `_conform_issues_json`, match/schedule columns carry `timing`, and
   `fbref_squad_rosters` (`scope: global`) keeps `stats_standard_combined` (`source_competition_id
   IS NULL`) only for verified `eligible_male` squads.
9. **Hybrid context + coarse `bronze_season` core (SofaScore, #2827 / epic #2826).** SofaScore registers
   an 18-table core schema with `context_columns: [source_tournament_id, source_season_id]` (`VARCHAR`),
   plus `league` (`SS-<tid>` / legacy label), `bronze_season` (verbatim Bronze `season` key), and
   `season_slug` alongside. Eleven match, schedule, and heatmap tables partition coarsely by
   `[bronze_season]` (62 partitions, `timing` legend on all columns and `raw_json`); seven season,
   structure, and profile tables stay unpartitioned (`CREATE OR REPLACE`, including seasonal
   `sofascore_player_profiles` and `sofascore_referee_profiles` slices per decision `2А`). Fields use
   `TRY_CAST` + `*_raw` twins without `_conform_issues_json`, and all 9 legacy pre-charter
   `sofascore_*.sql` tables were retired atomically with registration.
10. **Native entity/history core (Transfermarkt, #2848 / epic #2847).** Transfermarkt registers a
    16-table Wave 1 core schema with `context_columns: []` (all tables `scope: global`,
    `partitioning: []`, `CREATE OR REPLACE` via `silver_core_runner.py`). All 27 native post-`#2400`
    Bronze tables (847 columns) are mapped 100% in `field_assignment.tsv` (`13 transfermarkt_archive_*`
    tables excluded; 11 pilot tables / 10 logical sections deferred to Wave 2). Every table declares
    `pit_quality ∈ {revisioned, last_write}` and every column / `raw_json` declares
    `timing ∈ {identity, point_in_time, forecast, post_period, metadata}`. Keys normalize
    `UPPER(TRIM(competition_id))`, numeric IDs use `BIGINT` + `*_raw` (no `_conform_issues_json`),
    `transfer_id` stays `VARCHAR` (SHA-256 hex), "missing ≠ zero ≠ absent" is enforced (`fee_kind`,
    `fee_eur = 0` only for explicit `free transfer`, `is_value_removed`, `observation_status` +
    `status_reason`), changing states compress via windowed `LAG()` preserving `A→B→A` returns, and
    16 legacy/`*_v2` SQL files were retired atomically with registration.
11. **v2-only `[league, season]` core with as-of profile/stage snapshots (WhoScored, #2854 / epic #2853).**
    WhoScored registers a 22-table core schema with `context_columns: [league, season]` (`VARCHAR` slug,
    v2 generations `ws2`/`wsp2`/`wss2`/`wsc2`/`wspr2` only; legacy NULL-batch rows excluded). Twelve
    match, calendar, and pre-match tables partition by `[league, season]` with complete `timing` legends
    (pre-match tables partition independently of `whoscored_matches` so future fixtures stay intact;
    `whoscored_match_events` carries raw Opta events without SPADL and drops `source_raw_json`;
    `whoscored_team_match_stats` encodes `subcategory`/`stat` into `metric` for `shotZones` and recovers
    `minute` for `minutesWithStats`; `whoscored_preview_sections` normalizes NULL `heading` to `''`).
    Ten unpartitioned tables cover 4 global reference dicts, 2 global profiles (`whoscored_player_profiles`:
    `current_team_*`, `shirt_number`, `age`; `whoscored_player_characteristics`: `category`,
    `characteristic_level`, `level_class` — all marked `as_of_capture: true` with mandatory
    `profile_captured_at`; live `VIEW iceberg.silver.whoscored_player_profile_current` stays untouched), and 4 context stage snapshots
    with mandatory `snapshot_captured_at` (no pre-match ML use without a Gold as-of mart). Fields use
    `TRY_CAST` + `*_raw` twins without `_conform_issues_json`, and all 6 legacy pre-charter
    `whoscored_*.sql` tables were retired atomically with registration.

Unchanged: pure SELECT (R6), dedup canon (§4; FotMob orders by `_observed_at` then
`_ingested_at`; ESPN orders by `_ingested_at`, `_source_fetched_at`, `_batch_id`), the Silver/Gold
boundary (§2, R1), R2/R4, and the xref predicate (R3) whenever
xref is joined. FotMob Silver reads only the confirmed `bronze.fotmob_*_current` views.

Checker: **R7** (Layer A, ERROR) — a SQL file of a registered source not declared in its core
schema; declared names are exempt from R5. **S4** (Layer B) — a declared table's columns and types
must match the schema (missing/mistyped = ERROR, undeclared = WARN); S1 requires the context
columns for context-scoped tables instead of `league`/`season`.

---

## 9. Changelog

| Date | Change | Ref |
|---|---|---|
| 2026-06-07 | Charter created; checker + first audit. | feature/silver-charter-audit |
| 2026-06-08 | Layer B S2: sanction year-start `season` (13 tables) as WARN; §4/§7 updated. | #373 |
| 2026-06-08 | `sofascore_team_match` R2 resolved (#367): the cross-entity `minutes`/`assists` rollup from `silver.sofascore_player_match_aggregate` was dropped (it never matched on team_id — always NULL); columns kept as NULL placeholders to preserve the downstream schema. Table is now COMPLIANT single-source conform. | #367 |
| 2026-06-08 | `match_cards` / `match_substitutions` moved REVIEW→EXCEPTION (cross-source E3/E4 facts feeding thin `gold.fct_card` / `fct_substitution`); Gold migration tracked separately. | #368 / #382 |
| 2026-06-08 | #370 team-wave: 4 `*_team_season` rollups migrated Silver→Gold (`gold.*_team_season`, Stage 1.5 of `dag_transform_fbref_gold`); `fct_team_season_stats` + audit repointed; `fbref_team_season_profile` reclassified COMPLIANT; R1 detector tightened to require a match/event source. | #370 |
| 2026-10-31 | §8 source core schemas (first: FotMob): source context instead of the slug, global profiles, raw `*_json` remainder, source ids; checker R7 + S4. | #2016 |
| 2026-12-07 | §8: registered ClubElo (#2041) — seasonless/leagueless core schema: `context_columns: []`, all tables `scope: global` and unpartitioned (point 6); `club_key` identity, manifest `status='done'` fencing, match-column timing legend. | #2041 |
| 2026-12-18 | §8: registered ESPN (#2703, epic #2702) — 7 `context` tables partitioned by `(competition_slug, season_year)`, parent/deep fencing, unified `0..100` percentage scale, `has_xg` mask, per-column `timing` legend, 0 legacy exceptions (after #2708). | #2703 |
| 2026-12-18 | §8: registered FBref (#2713, epic #2712) — 19-table hybrid core schema: `context_columns: [source_competition_id, source_season_id]`, `season` slug alongside, 7 match+schedule tables partitioned by `[season]` + `timing` legend, 12 unpartitioned (`competition_seasons`, `standings`, `squad_rosters`, 9 season stats), `TRY_CAST` + `*_raw` twins. | #2713 |
| 2026-12-24 | §8: registered SofaScore (#2827, epic #2826) — 18-table core schema (`context_columns: [source_tournament_id, source_season_id]`, 11 match/schedule/heatmap tables partitioned by `[bronze_season]` + `timing` legend, 7 unpartitioned season/structure/profile tables incl. seasonal profiles per `2А`, `TRY_CAST` + `*_raw`, 9 legacy pre-charter SQL retired atomically). | #2827 |
| 2026-12-25 | §8: registered Transfermarkt (#2848, epic #2847) — 16-table Wave 1 native core schema (`context_columns: []`, `scope: global`, `partitioning: []`, 100% disposition of 27 native Bronze tables / 847 cols, 13 `transfermarkt_archive_*` excluded, 11 pilot tables deferred to Wave 2, `pit_quality` + `timing` on all columns, `UPPER(competition_id)`, `BIGINT` + `*_raw`, `transfer_id VARCHAR` SHA-256, `fee_kind`/`is_value_removed`/`observation_status`, `LAG()` `A→B→A`, 16 legacy/`*_v2` SQL retired atomically). | #2848 |
| 2026-12-25 | §8: registered WhoScored (#2854, epic #2853) — 22-table v2-only core schema (`context_columns: [league, season]`, 12 match/calendar/pre-match tables partitioned by `[league, season]` + `timing` legend, 10 unpartitioned reference/profile/stage-snapshot tables with `profile_captured_at`/`snapshot_captured_at`, `TRY_CAST` + `*_raw`, live `VIEW whoscored_player_profile_current` preserved, 6 legacy pre-charter SQL retired atomically). | #2854 |
