#!/usr/bin/env bash
# Приёмка изолированного контура SoFIFA v2 (Epic #2868, Wave 3).
# Только чтение (плюс мгновенный write-probe файл, удаляемый сразу в logs/raw/checkpoints).
# Код выхода 1, если хоть одна проверка не сошлась.
# Использование: bash deploy/sofifa/postdeploy_checks.sh [release-root]
set -uo pipefail
ENV_FILE="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
# shellcheck source=deploy/sofifa/env.sh
. "$(dirname "$0")/env.sh"
sofifa_load_env "$ENV_FILE" || exit 2
RELEASE="${1:-${SOFIFA_RELEASE_ROOT:?}}"
RUNTIME="${SOFIFA_RUNTIME_DIR:?}"
SCHED=sofifa-airflow-scheduler
METADB=sofifa-airflow-metadb
DAG_ID=dag_ingest_sofifa_v2
POOL_NAME=ingest_scraper_pool
EXPECTED_POOL_SLOTS="${SOFIFA_INGEST_POOL_SLOTS:-1}"
PSQL="timeout -k 5 30 docker exec $METADB psql -U airflow -d airflow -At -c"
FAILS=0
fail() { echo "  ✗ $*"; FAILS=$((FAILS + 1)); }
ok() { echo "  ✓ $*"; }

check_mounts() {
  local container="$1"; shift
  local actual dest expected got line
  actual=$(docker inspect -f '{{range .Mounts}}{{.Type}}:{{.Destination}}={{.Source}}{{"\n"}}{{end}}' "$container" | grep '^bind:' | sed 's/^bind://')
  for pair in "$@"; do
    dest=${pair%%=*}; expected=${pair#*=}
    got=$(printf '%s\n' "$actual" | grep -E "^$(printf '%s' "$dest" | sed 's/[][\.*^$]/\\&/g')=" | head -1 | cut -d= -f2-)
    if [ "$got" = "$expected" ]; then ok "$container $dest ← $expected"; else fail "$container $dest ← '${got:-<нет монта>}' (ожидалось $expected)"; fi
  done
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    dest=${line%%=*}
    case " $* " in *" $dest="*) ;; *) fail "$container: лишний bind-монт $line" ;; esac
  done <<< "$actual"
}

echo "== 0. Дерево: $RELEASE =="
[ -d "$RELEASE" ] && ok "каталог есть" || fail "нет каталога $RELEASE"
[ "$(stat -c %a "$RELEASE" 2>/dev/null)" = 755 ] && ok "права 755" || fail "права дерева не 755"
head=$(git -C "$RELEASE" --no-optional-locks rev-parse HEAD 2>/dev/null)
[ -n "$head" ] && ok "HEAD ${head:0:8}" || fail "HEAD не читается"
if status_out=$(git -C "$RELEASE" --no-optional-locks status --porcelain 2>/dev/null); then
  [ -z "$status_out" ] && ok "дерево чистое" || fail "в дереве правки"
else
  fail "git status не выполнился в $RELEASE"
fi
[ "${SOFIFA_RELEASE_ROOT:-}" = "$RELEASE" ] && ok "env-файл указывает на это дерево" || fail "env-файл указывает на '${SOFIFA_RELEASE_ROOT:-}'"

echo "== 1. Контейнеры, сети, монты, zero-proxy/zero-trino =="
for c in "$METADB" "$SCHED"; do
  health=$(docker inspect -f '{{.State.Health.Status}}' "$c" 2>/dev/null || echo missing)
  [ "$health" = "healthy" ] && ok "$c healthy" || fail "$c health='$health'"
done
nets=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{println $k}}{{end}}' "$SCHED" 2>/dev/null)
printf '%s\n' "$nets" | grep -qx "dp-storage" && ok "сеть dp-storage подключена" || fail "нет сети dp-storage"
printf '%s\n' "$nets" | grep -qx "dp-backend" && fail "ЗАПРЕЩЁННАЯ сеть dp-backend подключена" || ok "сеть dp-backend отсутствует"

check_mounts "$SCHED" \
  "/opt/airflow/dags=$RELEASE/dags" \
  "/opt/airflow/dags/.airflowignore=$RELEASE/deploy/sofifa/.airflowignore" \
  "/opt/airflow/scrapers=$RELEASE/scrapers" \
  "/opt/airflow/scripts=$RELEASE/scripts" \
  "/opt/airflow/configs=$RELEASE/configs" \
  "/opt/airflow/logs=$RUNTIME/logs" \
  "/opt/airflow/raw=$RUNTIME/raw" \
  "/opt/airflow/checkpoints=$RUNTIME/checkpoints"

clean_env=$(sofifa_clean_env_ok "$SCHED")
[ "$clean_env" = "1" ] && ok "zero-proxy/zero-trino env чист" || fail "найдены запрещённые proxy/trino env"

echo "== 2. Метабаза: import_error, ровно 1 DAG, пул =="
errs=$($PSQL "SELECT count(*) FROM import_error;")
[ "$errs" = "0" ] && ok "import_error = 0" || fail "import_error = '$errs'"
active=$($PSQL "SELECT count(*) FROM dag WHERE is_active;")
[ "$active" = "1" ] && ok "активных DAG = 1" || fail "активных DAG = '$active' (ожидалось 1)"
dag_row=$($PSQL "SELECT dag_id, is_active, is_paused, has_import_errors FROM dag WHERE dag_id='$DAG_ID';")
[ -n "$dag_row" ] && ok "$DAG_ID: $dag_row" || fail "$DAG_ID отсутствует в метабазе"
has_err=$($PSQL "SELECT has_import_errors FROM dag WHERE dag_id='$DAG_ID';")
[ "$has_err" = "f" ] && ok "$DAG_ID has_import_errors=f" || fail "$DAG_ID has_import_errors='$has_err'"
slots=$($PSQL "SELECT slots FROM slot_pool WHERE pool='$POOL_NAME';")
[ "$slots" = "$EXPECTED_POOL_SLOTS" ] && ok "$POOL_NAME = $slots" || fail "$POOL_NAME = '$slots' (ожидалось $EXPECTED_POOL_SLOTS)"

echo "== 3. Состояние вне дерева (uid 50000) =="
for sub in logs raw checkpoints; do
  d="$RUNTIME/$sub"
  [ -d "$d" ] && [ ! -L "$d" ] && ok "$d есть" || fail "нет каталога $d"
  [ "$(stat -c %u "$d" 2>/dev/null)" = "50000" ] && ok "$d владелец uid 50000" || fail "$d владелец не uid 50000"
  timeout -k 5 30 docker exec -u 50000 "$SCHED" sh -c "t=/opt/airflow/$sub/.postdeploy-write-probe; : > \"\$t\" && rm -f \"\$t\"" \
    && ok "/opt/airflow/$sub доступен на запись uid 50000" || fail "/opt/airflow/$sub не пишется uid 50000"
done

echo
[ "$FAILS" = 0 ] && { echo "ИТОГ: всё сошлось"; exit 0; }
echo "ИТОГ: не сошлось $FAILS"
exit 1
