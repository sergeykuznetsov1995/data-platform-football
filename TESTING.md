# Проверки из отдельной рабочей копии

## Какие тесты писать

Решение ревью 14.12.2026 (#2678):

- **Основа — golden-fixture тест парсера:** настоящая сохранённая страница или ответ API
  (`tests/fixtures/<source>/`) на входе → ожидаемые строки Bronze на выходе. Такой тест
  ловит реальные поломки и переживает рефакторинг.
- **Несколько сквозных проверок записи** на источник: идемпотентный повтор пачки,
  completeness guard при замене партиции, natural-key дедупликация.
- **Не пиши новые** тесты, которые проверяют порядок вызовов на моках («A вызвала B»),
  текст исходника (`read_text()`/`inspect.getsource`) или внутреннюю структуру. Если такой
  тест мешает правке, удали его в том же PR и замени golden-fixture тестом поведения.
  Массовую чистку старых тестов не проводи.
- Тест изменённого поведения обязателен для любой правки кода.

Все команды ниже выполняются из корня своей копии репозитория, не из смонтированного
production-дерева. Для smoke не нужны Docker, Airflow, `.env`, токены или доступ к
источникам. Установка пакетов требует package index или заранее подготовленного
локального wheelhouse; сами smoke-тесты работают offline.

## Быстрая проверка окружения

Профиль: Linux, Python **3.12** (проверен 3.12.3), pytest **9.0.3**. Создай отдельный
venv; не устанавливай и не обновляй пакеты в общем или production-окружении.
Ниже закреплены pytest и все его зависимости для Python 3.12/Linux:

```bash
python3.12 -m venv .venv-smoke
.venv-smoke/bin/python -m pip install --no-deps \
  pytest==9.0.3 iniconfig==2.3.0 packaging==26.2 pluggy==1.6.0 Pygments==2.20.0
.venv-smoke/bin/python -m pip check
env -u PYTEST_ADDOPTS -u PYTEST_PLUGINS \
  PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONDONTWRITEBYTECODE=1 \
  .venv-smoke/bin/python -m pytest -q -p no:cacheprovider \
  tests/unit/utils/test_sofascore_red_share.py
```

Ожидается **27 passed**, exit 0. Тест проверяет чистые функции и импорт без Airflow;
не делает HTTP/SQL-запросов и не запускает сервисы. Он подтверждает только этот
узкий offline-профиль, не корректность источника, full suite или production.
В уже подготовленном test-venv можно заменить путь к Python; сначала зафиксируй его
версию и `python -m pip check`. Наличие venv на конкретном сервере не является
предпосылкой клонирования проекта.

Автозагрузка внешних pytest-плагинов отключена, как в общем CI: плагины из соседних
пакетов (например, rerunfailures) могут открывать сокет ещё до запуска тестов.
Для теста, которому нужен плагин, подключай его явно через `-p` в соответствующем
профиле. Не ослабляй sandbox ради автозагрузки. `PYTEST_DISABLE_PLUGIN_AUTOLOAD`
не запрещает сеть тестируемому коду: offline-безопасность определяется выбранным тестом.

## Unit suite и обязательные CI

На общем сервере обязательным локальным runner является `dpf-pytest`: он сериализует
тяжёлые прогоны `tests/unit` через `flock`-очередь, запускает их с `nice -n 10` и
`ionice -c3`, отключает автозагрузку плагинов (`PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`)
и блокирует запуск из production-деревьев. Не запускай на хосте несколько локальных
`tests/unit` в обход `dpf-pytest`. Вне общего сервера (где `dpf-pytest` не установлен)
используй эквивалентный вызов: `env -u PYTEST_ADDOPTS -u PYTEST_PLUGINS
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONDONTWRITEBYTECODE=1 python -m pytest -q -p
no:cacheprovider ...`.

Между итерациями и перед PR запускай локально только затронутые тесты, детерминированно
выбранные `scripts/select_tests_by_diff.py` по diff ветки (`tests/fixtures/<src>/**`,
`configs/<src>/**` (включая `tests/unit/configs/test_tournament_source_ids.py` и связанные кросс-тесты) и
`deploy/<src>/**/*.{py,sh,patch,sql,sql.j2}` также маппятся на тесты `<src>`, тогда
как общие `tests/fixtures/bronze_schemas.json`, общие `configs/**` (`configs/medallion/**`,
`configs/seaweedfs/**` и т.п.), `deploy/shared_writer/**` и `deploy/shared_dependencies/**`
дают `FULL`). Локальный `FULL` (`dpf-pytest -q tests/unit`)
запускай для изменений высокого риска (определение — в `AGENTS.md`) и проверок host-only пломб WhoScored;
если переменные боевого окружения хоста мешают тестам, очищай среду через
`env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/root`. Обязательный CI `unit-suite`
использует тот же selector: маленькая изолированная правка получает focused tests, а не
полный suite, а `FULL` и крупные наборы (`>10` файлов) запускаются в CI параллельно
через `-p xdist -n auto --dist loadscope`. Тест изменённого поведения обязателен и не
заменяется одним наличием fixture.

Ночной workflow `.github/workflows/nightly-unit-suite.yml` прогоняет полный suite на master
и открывает issue при падении. В следующий рабочий цикл проверь его сбой или пропуск по SHA:
перед high-risk/зависимой правкой после пропуска запусти полный suite вручную; независимые
low-risk правки идут обычным маршрутом. Пропущенный nightly не считается PASS.

Для изменения только документации — содержимое, ссылки и загрузка; инструкции дополнительно
проверяются в новой сессии. Риск-based ревью описано в `AGENTS.md`; CI-гейты и защита ветки
сохраняются.

```bash
# focused-набор по diff ветки (staged+unstaged; новые файлы: сначала git add -N .)
selector_out="$(python3 scripts/select_tests_by_diff.py --worktree --pytest-args)" || exit 1
if [[ -n "$selector_out" ]]; then
  mapfile -t targets <<< "$selector_out"
  dpf-pytest -q "${targets[@]}"
else
  echo "затронутых unit-тестов нет"
fi
```

Полный профиль использует Python 3.12 и [requirements-ci.txt](requirements-ci.txt).
Airflow намеренно отсутствует: unit DAG-тесты используют stubs. Минимальный smoke-venv
не подходит для full suite. На общем сервере используй общий test-venv через `dpf-pytest`
(`/root/.venvs/dpf-test/bin/python`) и не создавай `.venv-test/` или `.local/` внутри
временного worktree (иначе `worktree_janitor.py` не сможет его снять). Если нужен
отдельный полный test-venv (например, на новом хосте или под свой lock-профиль),
создавай его в `/tmp/...` и передавай через `DPF_TEST_PYTHON`:

```bash
python3.12 -m venv /tmp/dpf-venv-test
/tmp/dpf-venv-test/bin/python -m pip install -r requirements-ci.txt
/tmp/dpf-venv-test/bin/python -m pip check
env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/root \
  DPF_TEST_PYTHON=/tmp/dpf-venv-test/bin/python \
  dpf-pytest -q tests/unit
```

Полный suite содержит проверки предпосылок рабочего хоста. На другом компьютере
они могут падать; сохраняй вывод и сравнивай с базой в таком же окружении. Не убирай
их ради зелёного результата. Процессные unit-тесты WhoScored используют явную
fixture с `/usr/bin/unshare`, версией util-linux 2.39.3 и двумя закреплёнными SHA256
сборок; остальные байты отвергаются. Fixture действует только в выбранных тестах,
production admission pins не меняет. Реальные PID namespaces, prctl, завершение
потомков и проверки metadata/seals сохраняются; нужен root Linux-хост с разрешением
на PID namespace. Проверки Python-зависимостей отдельно изолируют host-preflight;
негативные тесты helper подтверждают отказ до запуска worker.
Общий [CI unit-suite](.github/workflows/ci.yml)
явно исключает шесть WhoScored host-seal файлов; это существующее разделение CI и
локального full suite, не разрешение копировать исключения в локальную команду.
Source workflows в [.github/workflows](.github/workflows/) проверяют более глубокие
контракты и настоящий DagBag в образе. Их профили и обязательность сохраняются.

Не используй голый `pytest`: [pyproject.toml](pyproject.toml) выбирает всё `tests`,
включая live-интеграции. Не все offline-тесты лежат в `tests/unit`: например,
unit-проверки в [test_bi_catalog_scripts.py](tests/integration/test_bi_catalog_scripts.py)
выбираются явно в подготовленном test-venv:

```bash
env -u PYTEST_ADDOPTS -u PYTEST_PLUGINS \
  PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 PYTHONDONTWRITEBYTECODE=1 \
  python -m pytest -q tests/integration/test_bi_catalog_scripts.py -m unit
```

Состав общего автоматического гейта указан в [.github/workflows/ci.yml](.github/workflows/ci.yml);
весь каталог integration для offline-проверки не запускай.

## Offline-профили источников и FBref Make

Шесть [закреплённых test-профилей](requirements/test/README.md) сохраняют существующие
Python 3.11/3.12 и прямые/транзитивные версии успешных source CI. Это отдельные
Linux x86_64 CPython minor-профили с wheel hashes; зависимости приложения и
Airflow release constraints от них не меняются. Подготовка FBref:

```bash
python3.11 -m venv /tmp/dpf-fbref-test
. /tmp/dpf-fbref-test/bin/activate
python -m pip install --disable-pip-version-check --require-hashes \
  -r requirements/test/fbref-unit-py311.lock
python -m pip check
make test-fbref-offline
```

Make использует `python3` активированного venv; `PYTHON=/path/to/test-venv/bin/python`
выбирает другой тестовый интерпретатор. Локальный runner и
[FBref CI](.github/workflows/fbref-ci.yml) выбирают одинаковые обычные
`tests/unit/**/*fbref*.py` и пять maintenance/proxy extras. Runner очищает
`PYTEST_ADDOPTS`/`PYTEST_PLUGINS`, выключает autoload и возвращает exit pytest;
отсутствие pytest или FBref-тестов — ошибка. Сам runner не устанавливает пакеты
и не вызывает Compose; защита общего scheduler сохраняется.

Offline означает отсутствие запросов к источникам или production. Некоторые
control/proxy unit-тесты используют временные TCP-заглушки на `127.0.0.1`.
Среда, запрещающая любые sockets, не сможет запустить эти fixtures; для отдельной
локальной проверки используй штатное разрешение на loopback, сохраняя отключённую
автозагрузку плагинов и защитный wrapper. Production для этого не нужен.
PostgreSQL/S3 semantics, Compose render и реальные Airflow imports остаются
отдельными CI-проверками с временными сервисами. Wheelhouse-подготовка и обновление
профилей описаны в их README; новый lock должен пройти чистую установку и source checks.

## Интеграции и SQL

Интеграции, live HTTP, S3/Trino и реальный Airflow выполняются только по регламенту
затронутого источника из [карты](docs/operations/README.md), с установленными
эксплуатационными условиями. Пропущенный тест не подтверждает импорт DAG; CLI DagBag
не доказывает, что production scheduler перечитал доставленный код.

При изменении Silver SQL дополнительно выполни статический аудит в test-venv:

```bash
${DPF_TEST_PYTHON:-/root/.venvs/dpf-test/bin/python} scripts/audit_silver_charter.py --check
```

Сохраняй SHA, версии runtime, точные команды, exit code и число passed/failed/skipped.
Не называй прогон успешным при collection errors или неполном выводе.
