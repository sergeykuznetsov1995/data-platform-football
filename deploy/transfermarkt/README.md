# Контур Transfermarkt (#1387)

Свой Airflow (`transfermarkt-airflow`: metadb, init, scheduler, UI по профилю `ui` на
127.0.0.1:8084) и свой платный шлюз (`transfermarkt-gw`: `transfermarkt_gw`,
`filter_proxy.py --source-mode transfermarkt-only`, без суточного бюджета). Код — из
замороженного дерева `/opt/transfermarkt/releases/release-<sha8>`; логи и состояние —
в `/var/lib/dpf/transfermarkt`, вне дерева. В DagBag девять DAG. Текущие
паузы и запуски показывает метабаза изолированного Airflow.

## Основной сбор Bronze

В этом контуре `TM_INGEST_ENGINE=daily_refresh` выбирает активный сборщик для
`dag_ingest_transfermarkt`. Время расписания — 07:00 МСК. При допуске в расписание
сначала сверяют свежие страницы, квитанции и строки в Bronze по каждому разделу.
После решения владельца проверяют первый автоматический цикл.

Для записи требуются включённое разрешение `TM_STANDING_POLICY_ENABLED`, точные
таблицы Bronze и обе служебные таблицы `transfermarkt_core_receipts_v1` и
`transfermarkt_core_pages_v1` в действующей политике. Политика версии 9
охватывает все 35 таблиц Bronze нового сборщика и обе служебные таблицы; имена
прежнего сборщика в ней остаются, пока его линии есть в дереве. Получение оригиналов
и публикация полного реестра целей требуют работающего разрешённого источника.
При откате штатная доставка возвращает предыдущий релиз и сохранённые паузы.

## Установка (один раз, ничего на общем стеке)

1. `docker network create transfermarkt-net`
2. `install -d -m 0755 /etc/data-platform /opt/transfermarkt/releases`;
   `install -d -m 0700 /var/lib/dpf/transfermarkt /var/lib/dpf/transfermarkt/auto-deliver`;
   `install -d -o 50000 -g 0 -m 0750 /var/lib/dpf/transfermarkt/logs /var/lib/dpf/transfermarkt/gateway-state`
3. `/etc/data-platform/transfermarkt.env` (root, 0600) по `transfermarkt.env.example`:
   образы = образы контура SofaScore, `TRANSFERMARKT_AIRFLOW_DB_PASSWORD` и
   `TM_PROXY_CONTROL_TOKEN` — `openssl rand -hex 32` (токен обязан отличаться от
   `PROXY_FILTER_CONTROL_TOKEN` общего .env). Пул Decodo — только файлом
   `/etc/data-platform/transfermarkt-proxy-pool.decodo.json` (`TRANSFERMARKT_PROXY_POOL_FILE`, 0600), сам JSON в env не кладётся.
4. Автомат: `install -d /usr/local/libexec/transfermarkt` и
   `install -m 0755 deploy/transfermarkt/{auto_deliver.sh,rotate_state.sh,safe_auto_deliver_guard.py} /usr/local/libexec/transfermarkt/`,
   `install -m 0644 deploy/transfermarkt/env.sh /usr/local/libexec/transfermarkt/`.
5. Первое дерево: `bash deploy/transfermarkt/freeze_release.sh <master sha>`.

## Эксплуатация

- `deploy.sh <NEW> [<OLD>]`: коды 2 предпосылки, 4 контур занят (running-ран TM) или
  замок выката занят — бой не тронут, 5 шлюз, 6 импорт/приёмка, 7 паузы. Журнал —
  `/var/lib/dpf/transfermarkt/deploy.log`. Откат = `deploy.sh` старого дерева.
- Автомат (#2039): в любой час, когда полоса свободна и до ближайшего прогона
  `dag_discover_transfermarkt_registry` хватает запаса (дренаж + доставка + откат), доставляет
  `origin/master`, при провале откатывает. Одна попытка на sha (защёлка
  `auto-deliver/transfermarkt-auto-deliver-attempted-<sha8>`); полоса не освободилась или
  deploy.sh rc=4 — повтор того же sha через 6 ч. Три провальные попытки подряд — выключатель
  `auto-deliver/transfermarkt-auto-deliver.off`. Итог каждой попытки —
  `auto-deliver/transfermarkt-window-<дата>T<ЧЧММ>.env`.
- Полоса — те из ingest/backfill, что на непрерывном расписании (`dag.timetable_description`
  «Continuous Transfermarkt current…»). DAG на cron (ingest без квалификации, 04:00 UTC)
  внешний: пока идёт его прогон, дренаж не начинается, его ближайший запуск входит в дедлайн.
  Тайм-аут дренажа и нехватка запаса — исход `busy` (не провал), sha откладывается на 6 ч;
  сбой заморозки, недоступный master или молчащая метабаза возвращают полосу сразу.
- Дренаж полосы: автомат ждёт границы порций (в контуре нет running-прогона
  и задач в работе), записывает прежние паузы в `auto-deliver/transfermarkt-drain.env`, ставит
  полосу на паузу и доставляет. Посреди порции не паузит: Airflow 2 не двигает прогон паузного
  DAG. Дренаж дольше часа, стартовавший registry/silver, выключатель или бой = master —
  паузы полосы возвращаются из файла.
- Флаг дренажа `gateway-state/delivery-drain-until` (в контейнерах —
  `/opt/airflow/gateway-state/delivery-drain-until`, epoch «до когда»): пока он действует,
  `TransfermarktCurrentTimetable` не допускает новых порций, а идущая дорабатывает свой
  допуск ≤ 45 мин. Автомат пишет его на `DRAIN_MAX` (1 ч) при старте дренажа и ловит конец
  порции опросом внутри тика (до 4 мин); убирает после выката (успех, откат, rc=4), при любом
  прерывании дренажа и при разборе оборванной доставки. Битый, просроченный или отсутствующий
  флаг расписание игнорирует; если автомат умер, флаг истекает сам.
- `auto_deliver.sh --drill-rollback` — учения отката на копии принятого дерева.
- После успешной доставки автомат возвращает прежние паузы DAG и слоты общего
  ingest-пула. TM-пулы сохраняют значения нового релиза из `airflow_pools`:
  при выключенной истории её пулы остаются нулевыми. При откате возвращаются
  все прежние слоты и паузы из снимка. Отказ итоговой проверки записывается
  как `ACCEPTANCE result=0|X predicate=...`; `0` — несовпадение условия,
  `X` — чтение не удалось или ответ некорректен. Эти записи не доказывают
  прохождение предметной приёмки источника.
- `rotate_state.sh --dry-run` — что удалила бы ротация.
