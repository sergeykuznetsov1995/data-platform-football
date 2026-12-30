#!/usr/bin/env bash
# Гибкие приоритеты CPU для всех живых контейнеров (Этап 2 ревью инфраструктуры, 30.12.2026).
# Без перезапуска (docker update → cgroup cpuset + cpu-shares). Идемпотентно: трогает только расхождения.
#
# Режимы:
#   pin_cpus.sh / pin_cpus.sh --weights  — все ядра (0..N-1) + веса cpu-shares:
#       2048: хранилище, прокси-шлюзы, общие и главные Bronze-контуры
#       1024: trino, webserver, keycloak, jupyterhub, whoscored-release-registry
#        256: суточная склейка identity-*, редкий сбор sofifa-*, выключенные/неядровые сервисы
#   pin_cpus.sh --check                  — только показать расхождения (ничего не пишет)
#   pin_cpus.sh --legacy-pin             — быстрый откат к старому делению (trino=0-5, остальные=6-15, shares=1024)
#   pin_cpus.sh --undo                   — все ядра (0..N-1) и ровные shares=1024
set -euo pipefail

ALL_CPUS="0-$(( $(nproc) - 1 ))"
TRINO_CPUS="${TRINO_CPUS:-0-5}"
OTHER_CPUS="${OTHER_CPUS:-6-15}"
mode="${1:-apply}"
LOG="${PIN_LOG:-/var/lib/dpf/watchdog/pin_cpus.log}"
now() { TZ=Europe/Moscow date '+%F %T МСК'; }

case "$mode" in
  apply|--weights|--check|--legacy-pin|--undo) ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac

desired_shares() {
  local name="$1"
  case "$name" in
    identity-airflow-*|sofifa-airflow-*|openmetadata-*|opensearch|superset*|redis|claude-desktop-*) echo 256 ;;
    trino|*webserver*|keycloak|jupyterhub|whoscored-release-registry) echo 1024 ;;
    *) echo 2048 ;;
  esac
}

changed=0
while read -r id; do
  [ -n "$id" ] || continue
  name=$(docker inspect -f '{{.Name}}' "$id" | sed 's|^/||')
  cur_cpuset=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$id")
  cur_shares=$(docker inspect -f '{{.HostConfig.CpuShares}}' "$id")
  case "$mode" in
    apply|--weights|--check)
      want_cpuset="$ALL_CPUS"
      want_shares="$(desired_shares "$name")"
      ;;
    --legacy-pin)
      want_cpuset="$OTHER_CPUS"
      [ "$name" = trino ] && want_cpuset="$TRINO_CPUS"
      want_shares=1024
      ;;
    --undo)
      want_cpuset="$ALL_CPUS"
      want_shares=1024
      ;;
  esac
  if [ "$cur_cpuset" = "$want_cpuset" ] && [ "$cur_shares" = "$want_shares" ]; then
    continue
  fi
  if [ "$mode" = --check ]; then
    echo "DIFF $name cpuset='$cur_cpuset'->'$want_cpuset' shares='$cur_shares'->'$want_shares'"
  else
    mkdir -p "$(dirname "$LOG")"
    docker update --cpuset-cpus "$want_cpuset" --cpu-shares "$want_shares" "$id" >/dev/null
    echo "$(now) SET $name cpuset='$cur_cpuset'->'$want_cpuset' shares='$cur_shares'->'$want_shares'" | tee -a "$LOG"
  fi
  changed=$((changed + 1))
done < <(docker ps -q)

if [ "$mode" = --check ]; then
  echo "расхождений: $changed"
elif [ "$mode" = --legacy-pin ]; then
  mkdir -p "$(dirname "$LOG")"
  echo "$(now) изменено контейнеров: $changed (mode=$mode, trino=$TRINO_CPUS, others=$OTHER_CPUS)" | tee -a "$LOG"
else
  mkdir -p "$(dirname "$LOG")"
  echo "$(now) изменено контейнеров: $changed (mode=$mode, all_cpus=$ALL_CPUS)" | tee -a "$LOG"
fi
