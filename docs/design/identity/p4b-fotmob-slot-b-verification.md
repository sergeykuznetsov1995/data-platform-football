# Контрольная проверка слоя `identity` на полном слоте FotMob (`slot='b'`) (`#2888`, Этап 1)

> Дата снятия среза: **`2026-12-27 15:21:59 МСК`** (`2026-12-27T12:21:59Z`).
> Режим: **строго read-only к живому Trino**, публикация — только в локальный `SqlCatalog`.
> `iceberg.ops.fotmob_reader_state`: **`active_slot = 'b'`**, **`revision = '2'`**, `updated_at = '2026-12-26 22:20:41.800000'` (`27.12 01:20:41 МСК`).

## 1. Сравнение входных объёмов (`slot='a'` → `slot='b'`)

| Таблица Серебра | До (`27.12 00:36 МСК`, slot `a`) | После (`27.12 15:21 МСК`, slot `b`) | Изменение |
| --- | ---: | ---: | ---: |
| `fotmob_matches` | `65 438` | **`866 076`** | `+800 638` (`13,2×`) |
| `fotmob_competitions` | — | **`563`** | — |
| `fotmob_players` | — | **`90 482`** | — |
| `sofascore_matches_2526_2627` | `117 416` | **`117 549`** | `+133` |
| `whoscored_matches` | `1 243` | **`1 243`** | `0` |
| `espn_matches_2025_2026` | `37 547` | **`37 567`** | `+20` |
| `fbref_matches_2526_2627` | `15 534` | **`15 549`** | `+15` |
| `clubelo_club` | `2 131` | **`2 131`** | `0` |
| `transfermarkt_clubs` | `17 374` | **`17 904`** | `+530` |

## 2. Итог сквозного прогона на локальном Iceberg (`SqlCatalog`)

База состояния: копия P4a (`Reep OFF`, `53 079` сущностей, `133 541` активных ссылок, `4 085 247` строк `ref_reep_bridge`) + свежий манифест `slot='b'`.

- **Pass 1 (первичная публикация 14 таблиц + `identity_manifest` с манифестом `slot='b'`):** `11,87 с`, **`11` снапшотов**, **`4 637 569` строк**, пик RSS **`1 420,5 MB`** (в пределах бюджета `4 GB`).
- **Pass 2 (повтор на том же срезе):** `9,86 с`, **`zero_diff = true`**, **`0` изменений в DuckDB**, **`0` новых снапшотов в Iceberg**, `manifest_published = false`.
- **Предохранитель и инварианты view:** `circuit_breaker.ok = true`, `view_invariants.all_ok = true`, `duplicate_source_refs = 0`, `non_live_in_current_entity = 0`, `non_live_in_source_ref = 0`, `strict_leaks = 0`, `duplicate_players_in_view = 0`, `duplicate_matches_in_view = 0`.
- **Очередь:** `open_total = 6 668`, `new_in_run = 0` (`growth_alert_triggered = false`).
- **Артефакты (вне Git):** `.local/tasks/2888-identity-p4b-rollout-prep/fotmob_b_summary.json`, `.local/tasks/2888-identity-p4b-rollout-prep/fotmob_b_slice/`, `.local/tasks/2888-identity-p4b-rollout-prep/monitoring_report.json`.
