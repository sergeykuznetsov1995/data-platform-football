# Переподпись стоячих политик Transfermarkt

Политики актуалки (`standing_approval_policy.json`), реестра
(`standing_registry_policy.json`) и достижений
(`achievements_standing_approval_policy.json`) разрешают только записанные в них
DAG, таблицы и бюджеты. Истечение запрещает запуск; предупреждение ежедневной
сводки этого запрета не отменяет. Исторический `dag_backfill_transfermarkt` и
`standing_backfill_policy.json` выведены из эксплуатации в #2950.

1. Согласовать с владельцем переподпись и отдельно merge/выкатку. В каждой
   политике увеличить `policy_version`, поставить дату решения в `approved_at`
   (UTC) и `expires_at` минимум через 12 календарных месяцев. Остальные поля,
   включая `approved_by`, лимиты, concurrency и таблицы, сохранить.
2. Проверить загрузку через `load_standing_policy`, новые версии, даты и
   неизменность остальных полей; выполнить конфигурационные тесты и тесты
   ежедневного отчёта. Полный unit suite и обязательные CI — перед PR.
3. Версия и даты входят в канонический SHA256 политики. Новые запуски должны
   получить новый хеш из доставленного файла. Не переписывать старые manifest,
   journal, checkpoints, batch identity или сохранённые хеши ради продолжения.
4. Проверить незавершённые запуски до доставки: исторический батч с телом старой
   политики сохраняет её ограничения и срок; действительными должны быть обе
   политики. Переподпись не продлевает разрешение старого батча. Legacy-батч без
   тела при несовпадении хеша может перейти в `WAITING_POLICY`; для продолжения
   нужно его исходное разрешение и штатная процедура восстановления. Правила
   совместимости версий, claim fences, completeness и DQ не ослаблять.
5. Доставлять по [регламенту контура](../../../deploy/transfermarkt/README.md)
   после разрешения владельца и снятия удержаний приёмки. Проверить версии и
   хеши реально используемых файлов во всех трёх контурах и новых запусках.
6. Ежедневный `transfermarkt_daily_report.py` в режиме `--report-json` добавляет
   в `summary` тревогу для каждой политики, которой осталось строго меньше
   30 дней, включая просроченные; ошибки чтения также видны в сводке. Часы —
   текущее UTC, независимо от исторического `--as-of`. Проверить тестовые
   29/30/31 дней и истечение; затем подтвердить получение владельцем ежедневной
   сводки из реально используемых политик. Один stdout или лог не доказывает
   доставку тревоги. Внешний watchdog и cron этой процедурой не меняются.

Переподпись 28.10.2026: версии актуалки/реестра/истории — 6/3/4,
`approved_at = 2026-10-28T00:00:00Z`, `expires_at = 2027-10-28T00:00:00Z`.
Parser/schema revision, формат данных, кеш и career-write-intents не меняются.

Обновление Zero-Trino PyIceberg (#2949, #2727): `standing_approval_policy.json`
v10 (убраны устаревшие `transfermarkt_referee_season_aggregates` и
`transfermarkt_referee_receipts_v1`), `standing_registry_policy.json` v4
(убраны снятые `silver.transfermarkt_competitions_v2` и
`silver.transfermarkt_competition_editions_v2`),
`achievements_standing_approval_policy.json` v2
(`ops.transfermarkt_achievement_receipts_v1` → `ops.transfermarkt_core_receipts_v1`).

Очистка монолита (#2950): `standing_approval_policy.json` v11 сокращена с 60 до
37 живых Core-таблиц (35 таблиц `core.CORE_TABLES`, `ops.transfermarkt_core_pages_v1`
и `ops.transfermarkt_core_receipts_v1`); политика проверяется в `daily_refresh`
(флаг, `dag_id`, срок действия и наличие обязательных таблиц).
`standing_backfill_policy.json` удалена вместе с `dag_backfill_transfermarkt`.
