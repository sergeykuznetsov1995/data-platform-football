#!/usr/bin/env bash
# #1937: выделить Trino свои ядра, остальным контейнерам — остальные. Живые контейнеры,
# без перезапуска (docker update → cgroup cpuset). Идемпотентно: меняет только то, что отличается.
# Использование: pin_cpus.sh            — применить (TRINO_CPUS=0-5, OTHER_CPUS=6-15 по умолчанию)
#               pin_cpus.sh --check    — только показать расхождения
#               pin_cpus.sh --undo     — вернуть всем контейнерам все ядра (0-15)
# Контейнер, пересозданный доставкой, теряет cpuset — скрипт нужно перезапускать (cron раз в 10 мин).
set -euo pipefail
TRINO_CPUS=${TRINO_CPUS:-0-5}
OTHER_CPUS=${OTHER_CPUS:-6-15}
ALL_CPUS=0-$(( $(nproc) - 1 ))
mode=${1:-apply}
LOG=${PIN_LOG:-/root/data-platform-football/.local/tasks/1937/pin_cpus.log}
now() { TZ=Europe/Moscow date '+%F %T МСК'; }
changed=0
while read -r id; do
  name=$(docker inspect -f '{{.Name}}' "$id" | sed 's|^/||')
  cur=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$id")
  want=$OTHER_CPUS
  [ "$name" = trino ] && want=$TRINO_CPUS
  [ "$mode" = --undo ] && want=$ALL_CPUS
  [ "$cur" = "$want" ] && continue
  if [ "$mode" = --check ]; then
    echo "DIFF $name cpuset='$cur' -> '$want'"
  else
    docker update --cpuset-cpus "$want" "$id" >/dev/null
    echo "$(now) SET $name cpuset='$cur' -> '$want'" | tee -a "$LOG"
  fi
  changed=$((changed + 1))
done < <(docker ps -q)
[ "$mode" = --check ] && echo "расхождений: $changed" || echo "$(now) изменено контейнеров: $changed (trino=$TRINO_CPUS, остальные=$OTHER_CPUS)" | tee -a "$LOG"
