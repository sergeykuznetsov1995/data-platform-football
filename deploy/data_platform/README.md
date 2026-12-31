# Базовый контур `data-platform`: единый `prod.override.yaml` (Этап 2)

Заменяет старую разрозненную цепочку из 9 overlay-файлов, разбросанных по `/root/whoscored-954-runtime/`, `/root/stack-recovery/`, `/root/dpf-whoscored-engine29/` и `.local/tasks/1896/.../trino-484.yaml`.

## Важная находка при разборе старой цепочки из 10 файлов

По меткам `com.docker.compose.project.config_files` живых контейнеров выяснилось, что 2 файла из вывода `docker compose ls` принадлежали **только** контейнеру `flaresolverr` и **опасны** при применении ко всему стеку:
- `/root/dpf-whoscored-engine29/compose.seaweedfs-supervised.yaml` — переводит хранилище с `weed mini` на 4-плоскостную схему и **удаляет `seaweedfs-s3`** (`!reset null`).
- `/root/whoscored-954-runtime/admission-10e3d64-20260717T2115Z/digest-only.yaml` — старый июльский пин `airflow-scheduler`, конфликтующий с боевым пином из `deploy-949/prod.override.yaml`.

Единый файл `deploy/data_platform/prod.override.yaml` **исключает** оба опасных файла и сохраняет точный боевой паритет по всем 14 работающим контейнерам `data-platform` (плюс добавляет гибкие веса `cpu_shares`).

## Состав файлов

- `prod.override.yaml` — единственный override поверх базового `compose.yaml` (включая `deploy.resources.limits.pids`: `8192` для `trino`/`flaresolverr`, `4096` для остальных 12 сервисов).
- `whoscored-release-registry.compose.yaml` — версионируемый рецепт standalone-реестра `127.0.0.1:5000` (`pids: 4096`).
- `platform.env.example` — канонический шаблон несекретных путей для `/etc/data-platform/platform.env` (#2882, Волна 3).
- `verify_live_parity.py` — read-only сверка рендера Compose с живыми контейнерами (`--layout auto|legacy|target`, `--services <csv>`, без чтения и вывода секретов).

## Проверка паритета (read-only)

```bash
# Legacy (до волны 3)
python3 deploy/data_platform/verify_live_parity.py \
  --base-dir /root/dpf-whoscored-merge \
  --override deploy/data_platform/prod.override.yaml

# Целевой 3-слойный layout (#2882, после волны 3)
python3 deploy/data_platform/verify_live_parity.py \
  --base-dir /opt/data-platform/base-tree \
  --override deploy/data_platform/prod.override.yaml
```

## Точечное обновление сервиса (строго с разрешения владельца)

```bash
# После переезда (Волна 3)
docker compose -p data-platform \
  --project-directory /opt/data-platform/base-tree \
  --env-file /etc/data-platform/platform.env \
  -f /opt/data-platform/base-tree/compose.yaml \
  -f /root/data-platform-football/deploy/data_platform/prod.override.yaml \
  up -d --no-deps <service>
```

## Двухфазный переезд Волны 3 (`deploy/watchdog/stage4_wave3_cutover.sh`)

- `--check` — read-only диагностика всех 14 контейнеров, реестра, 6 метабаз и legacy-папок.
- `--stage` — онлайн-подготовка `/opt/data-platform/base-tree` (побайтовая копия живого дерева), `/var/lib/dpf/data-platform/*` и `/etc/data-platform/*` без рестартов.
- `--apply-app-layer` / `--apply-app-layer-bg` — переезд реестра и 8 app-сервисов + `--cleanup-app-legacy`.
- `--apply-core-storage` / `--apply-core-storage-bg` — переезд `postgres`, `seaweedfs*`, `lakekeeper`, `trino` при 0 активных задач во всех 6 метабазах + `--cleanup-base-tree-legacy`.
