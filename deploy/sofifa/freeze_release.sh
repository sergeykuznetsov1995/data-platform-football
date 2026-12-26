#!/usr/bin/env bash
# Заморозка дерева контура SoFIFA v2 (Epic #2868, Wave 3).
# Использование: bash deploy/sofifa/freeze_release.sh <sha>
# Переменные — из $SOFIFA_ENV_FILE (по умолчанию /etc/data-platform/sofifa.env):
#   SOFIFA_SOURCE_REPO, SOFIFA_RELEASES_DIR.
# Дальше: bash deploy/sofifa/deploy.sh <дерево>.
set -euo pipefail

# Дерево монтируется read-only под uid 50000; явный umask исключает 0700/0600.
umask 0022

SHA="${1:?sha коммита для заморозки}"
ENV_FILE="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
# shellcheck source=deploy/sofifa/env.sh
. "$(dirname "$0")/env.sh"
sofifa_load_env "$ENV_FILE" || exit 2
: "${SOFIFA_SOURCE_REPO:?}" "${SOFIFA_RELEASES_DIR:?}"

[ -d "$SOFIFA_RELEASES_DIR" ] || { echo "нет каталога релизов $SOFIFA_RELEASES_DIR" >&2; exit 1; }
TMP_TREE=$(mktemp -d "$SOFIFA_RELEASES_DIR/freeze.XXXXXX")
trap 'rm -rf "$TMP_TREE"' EXIT

# Без --shared: релиз не должен зависеть от gc в исходном репозитории.
git clone -q "$SOFIFA_SOURCE_REPO" "$TMP_TREE"
git -C "$TMP_TREE" checkout -q --detach "$SHA"

for f in dags/dag_ingest_sofifa_v2.py \
         dags/scripts/run_sofifa_v2_scraper.py \
         scrapers/sofifa_v2/__init__.py \
         scrapers/sofifa_v2/contracts.py \
         scrapers/sofifa_v2/planner.py \
         scrapers/sofifa_v2/raw_store.py \
         scrapers/sofifa_v2/checkpoint.py \
         scrapers/sofifa_v2/transport.py \
         scrapers/sofifa_v2/parsers.py \
         scrapers/sofifa_v2/writer.py \
         deploy/sofifa/.airflowignore \
         deploy/sofifa/airflow.compose.yaml \
         deploy/sofifa/sofifa.env.example \
         deploy/sofifa/env.sh \
         deploy/sofifa/freeze_release.sh \
         deploy/sofifa/deploy.sh \
         deploy/sofifa/postdeploy_checks.sh \
         deploy/sofifa/safe_auto_deliver_guard.py; do
  [ -s "$TMP_TREE/$f" ] || { echo "ОШИБКА: в $SHA нет $f — коммит старше рецепта SoFIFA v2 W3" >&2; exit 1; }
done

GIT_SHA=$(git -C "$TMP_TREE" rev-parse --short=8 HEAD)
TREE="$SOFIFA_RELEASES_DIR/release-${GIT_SHA}"
[ -e "$TREE" ] && { echo "ОШИБКА: $TREE уже существует" >&2; exit 1; }
mv "$TMP_TREE" "$TREE"
trap - EXIT

chmod 755 "$TREE"

echo "дерево заморожено: $TREE (sha $GIT_SHA)"
echo "дальше: bash deploy/sofifa/deploy.sh $TREE"
