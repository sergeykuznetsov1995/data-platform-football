# Общий барьер checkout. Вызывается только под flock автомата (B6 наследует fd 9).
# Журнал намерения пишется ДО UPDATE: SIGKILL не теряет владение паузами.
# При неподтверждённом checkout паузы остаются до восстановления/ручного разбора.
fotmob_standard_delivery_window_open() {
  local hm
  hm=$(date -u +%H%M)
  [ "$hm" -ge 1945 ] && [ "$hm" -le 2320 ]
}

fotmob_emergency_delivery_window_open() {
  local start end now
  start=${FOTMOB_EMERGENCY_WINDOW_START_EPOCH:-}
  end=${FOTMOB_EMERGENCY_WINDOW_END_EPOCH:-}
  [ -n "${TARGET:-}" ] && [ "${FOTMOB_EMERGENCY_WINDOW_TARGET:-}" = "$TARGET" ] || return 1
  case "$start" in ''|*[!0-9]*) return 1 ;; esac
  case "$end" in ''|*[!0-9]*) return 1 ;; esac
  [ "$start" -lt "$end" ] && [ $((end - start)) -le 14400 ] || return 1
  now=$(date -u +%s)
  [ "$now" -ge "$start" ] && [ "$now" -le "$end" ] || return 1
  [ $((end + 2400 - now - 1800)) -gt 0 ]
}

fotmob_delivery_window_open() {
  if fotmob_standard_delivery_window_open; then
    return 0
  fi
  fotmob_emergency_delivery_window_open
}

fotmob_delivery_safe_left() {
  local hms now
  hms=$(date -u +%H%M%S)
  if fotmob_standard_delivery_window_open; then
    echo $((86400 - 10#${hms:0:2} * 3600 - 10#${hms:2:2} * 60 - 10#${hms:4:2} - 1800))
    return 0
  fi
  if fotmob_emergency_delivery_window_open; then
    now=$(date -u +%s)
    echo $((FOTMOB_EMERGENCY_WINDOW_END_EPOCH + 2400 - now - 1800))
    return 0
  fi
  echo -1
}

barrier_sql() {
  timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$FOTMOB_METADB_CONTAINER" \
    psql -X -q -v ON_ERROR_STOP=1 -U airflow -d airflow -tA -c "$1"
}
barrier_init() {
  BARRIER_JOURNAL="$FOTMOB_STATE_DIR/fotmob-delivery-pauses"
  BARRIER_VAR_KEY="fotmob.delivery_barrier.v1"
  # Keep retired C1/legacy DAGs in the optional allow-list so 7->2 cutover and
  # 2->7 rollback still pause, drain, and restore any row present in metadb
  # without failing once those rows are gone.
  BARRIER_DAGS="'dag_orchestrate_fotmob','dag_trigger_fotmob_daily','dag_refresh_fotmob','dag_backfill_fotmob','dag_collect_fotmob_players','dag_refresh_fotmob_c1'"
}
barrier_journal_valid() {
  local lines nl_lines unique_dags
  [ -f "$BARRIER_JOURNAL" ] && [ ! -L "$BARRIER_JOURNAL" ] || return 1
  lines=$(grep -c '^' "$BARRIER_JOURNAL" || true)
  nl_lines=$(wc -l < "$BARRIER_JOURNAL" | tr -d ' ')
  [ "$lines" -ge 1 ] && [ "$lines" -le 6 ] && [ "$nl_lines" = "$lines" ] || return 1
  [ "$(grep -cE '^dag_orchestrate_fotmob\|[tf]$' "$BARRIER_JOURNAL")" = 1 ] || return 1
  ! grep -qvE '^dag_(orchestrate_fotmob|trigger_fotmob_daily|refresh_fotmob|backfill_fotmob|collect_fotmob_players|refresh_fotmob_c1)\|[tf]$' "$BARRIER_JOURNAL" || return 1
  unique_dags=$(cut -d'|' -f1 "$BARRIER_JOURNAL" | sort -u | wc -l | tr -d ' ')
  [ "$unique_dags" = "$lines" ]
}
barrier_release() {
  local dag paused restored sql=""
  barrier_init
  if [ ! -e "$BARRIER_JOURNAL" ] && [ ! -L "$BARRIER_JOURNAL" ]; then return 0; fi
  barrier_journal_valid || return 1
  while IFS='|' read -r dag paused; do
    case "$dag" in
      dag_orchestrate_fotmob|dag_trigger_fotmob_daily|dag_refresh_fotmob|dag_backfill_fotmob|dag_collect_fotmob_players|dag_refresh_fotmob_c1) ;;
      *) return 1 ;;
    esac
    case "$paused" in
      f) sql+="UPDATE dag SET is_paused=false WHERE dag_id='$dag';" ;;
      t) ;; # Исходную паузу не снимаем.
      *) return 1 ;;
    esac
  done < "$BARRIER_JOURNAL"
  restored=$(barrier_sql "BEGIN; DELETE FROM variable WHERE key='$BARRIER_VAR_KEY'; $sql SELECT count(*) FROM dag WHERE dag_id IN ($BARRIER_DAGS) AND is_paused=false; COMMIT;") || return 1
  [ "$restored" = "$(grep -c '|f$' "$BARRIER_JOURNAL" || true)" ] || return 1
  rm -f -- "$BARRIER_JOURNAL"
}
# Живая работа: 0 — нет, 1 — есть, 2 — проверка не удалась.
barrier_idle() {
  local active host_rc container_rc
  active=$(barrier_sql "SELECT (SELECT count(*) FROM dag_run WHERE dag_id IN ($BARRIER_DAGS,'dag_ingest_fotmob') AND state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE dag_id IN ($BARRIER_DAGS,'dag_ingest_fotmob') AND state IN ('running','queued','scheduled','restarting','deferred','up_for_retry','up_for_reschedule'));") || return 2
  pgrep -f "dags/scripts/run_fotmob_scrape[r].py|$FOTMOB_CAMPAIGN_DIR/[d]river.sh|run-id fotmob-his[t]-" >/dev/null 2>&1
  host_rc=$?
  [ "$host_rc" -le 1 ] || return 2
  timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$FOTMOB_SCHEDULER_CONTAINER" \
    pgrep -f 'run_fotmob_scrape[r].py|run-id fotmob-his[t]-' >/dev/null 2>&1
  container_rc=$?
  [ "$container_rc" -le 1 ] || return 2
  [ "$active" = 0 ] && [ "$host_rc" = 1 ] && [ "$container_rc" = 1 ] || return 1
}
barrier_acquire() {
  local snapshot tmp paused idle deadline left dag owned="''"
  barrier_init
  if [ ! -e "$BARRIER_JOURNAL" ] && [ ! -L "$BARRIER_JOURNAL" ]; then
    snapshot=$(barrier_sql "SELECT dag_id, is_paused FROM dag WHERE dag_id IN ($BARRIER_DAGS) ORDER BY dag_id;") || return 1
    [ -n "$snapshot" ] || return 1
    [ "$(printf '%s\n' "$snapshot" | wc -l)" -ge 1 ] && [ "$(printf '%s\n' "$snapshot" | wc -l)" -le 6 ] || return 1
    printf '%s\n' "$snapshot" | grep -qxE 'dag_orchestrate_fotmob\|[tf]' || return 1
    tmp=$(mktemp "$FOTMOB_STATE_DIR/.fotmob-pauses.XXXXXX") || return 1
    printf '%s\n' "$snapshot" > "$tmp" && mv -T -- "$tmp" "$BARRIER_JOURNAL" || return 1
  fi
  barrier_journal_valid || return 1
  while IFS='|' read -r dag paused; do
    [ "$paused" != f ] || owned+=",'$dag'"
  done < "$BARRIER_JOURNAL"
  deadline=$(($(date -u +%s) + ${BARRIER_WAIT:-120}))
  while :; do
    # Paused DAG не планирует даже finalize текущего DagRun. Замораживаем
    # только завершившихся производителей; живые сохраняют возможность drain.
    # Блокировка dag сериализует паузу с созданием scheduled DagRun. Если
    # queued/running запуск всё же появился (например, ручной), снимаем лишь
    # собственную паузу и повторяем drain. Исходные паузы владельца сохраняем.
    paused=$(barrier_sql "BEGIN; INSERT INTO variable (key, val, is_encrypted) VALUES ('$BARRIER_VAR_KEY', '1', false) ON CONFLICT (key) DO UPDATE SET val = EXCLUDED.val, is_encrypted = false; SELECT dag_id FROM dag WHERE dag_id IN ($BARRIER_DAGS) FOR UPDATE; UPDATE dag SET is_paused=true WHERE dag_id IN ($BARRIER_DAGS) AND NOT EXISTS (SELECT 1 FROM dag_run WHERE dag_run.dag_id=dag.dag_id AND state IN ('running','queued')); UPDATE dag SET is_paused=false WHERE dag_id IN ($owned) AND EXISTS (SELECT 1 FROM dag_run WHERE dag_run.dag_id=dag.dag_id AND state IN ('running','queued')); SELECT CASE WHEN count(*) FILTER (WHERE dag_id = 'dag_orchestrate_fotmob') = 1 AND bool_and(is_paused) THEN 0 ELSE 1 END FROM dag WHERE dag_id IN ($BARRIER_DAGS); COMMIT;") || return 1
    paused=${paused##*$'\n'}
    case "$paused" in 0|1) ;; *) return 1 ;; esac
    idle=0
    barrier_idle || idle=$?
    [ "$idle" -le 1 ] || return 1
    if [ "$paused" = 0 ] && [ "$idle" = 0 ]; then
      echo 'BARRIER: пауза производителей подтверждена'
      echo 'BARRIER: живая работа завершена'
      return 0
    fi
    left=$((deadline - $(date -u +%s)))
    [ "$left" -gt 0 ] || return 1
    sleep 2
  done
}
barrier_ignore_md5() {
  local source host_sum container_sum
  source=$(timeout -k 5 "${METADB_TIMEOUT:-30}" docker inspect --format \
    '{{range .Mounts}}{{if and (eq .Type "bind") (eq .Destination "/opt/airflow/dags/.airflowignore")}}{{println .Source}}{{end}}{{end}}' \
    "$FOTMOB_SCHEDULER_CONTAINER") || return 1
  [[ "$source" = /* && "$source" != *$'\n'* ]] && [ -f "$source" ] || return 1
  # Эталон обязан быть вне checkout-дерева, включая симлинки.
  case "$(realpath -e "$source")" in "$(realpath -e "$TREE")"/*) return 1 ;; esac
  host_sum=$(md5sum -- "$source") || return 1
  container_sum=$(timeout -k 5 "${METADB_TIMEOUT:-30}" docker exec "$FOTMOB_SCHEDULER_CONTAINER" md5sum /opt/airflow/dags/.airflowignore) || return 1
  host_sum=${host_sum%% *}; container_sum=${container_sum%% *}
  [[ "$host_sum" =~ ^[0-9a-f]{32}$ ]] || return 1
  # 2 — контейнер видит не эталон: лечится рестартом scheduler.
  [ "$host_sum" = "$container_sum" ] || return 2
  printf '%s\n' "$container_sum"
}
# Эталон в BARRIER_MD5. Отвязанный bind лечится рестартом scheduler под
# удержанным барьером: рестарт заново резолвит bind на эталон.
barrier_rebind_ignore() {
  local deadline rc=0
  BARRIER_MD5=$(barrier_ignore_md5) || rc=$?
  [ "$rc" = 0 ] && return 0
  [ "$rc" = 2 ] || return 1
  barrier_idle || return 1
  timeout -k 5 "${RESTART_TIMEOUT:-120}" docker restart "$FOTMOB_SCHEDULER_CONTAINER" >/dev/null || return 1
  deadline=$(($(date -u +%s) + ${REBIND_WAIT:-120}))
  until BARRIER_MD5=$(barrier_ignore_md5); do
    [ "$(date -u +%s)" -lt "$deadline" ] || return 1
    sleep 5
  done
  echo "BARRIER: блок-лист отвязан $1 — рестарт scheduler, эталон восстановлен ($BARRIER_MD5)"
}
barrier_checkout() {
  local before after safe_left
  if [ "$(realpath -m "$TREE")" != "$(realpath -m "$FOTMOB_RELEASE_ROOT")" ]; then
    git -C "$TREE" checkout "$@"
    return $?
  fi
  barrier_acquire || { echo 'BARRIER: отказ, checkout запрещён' >&2; return 1; }
  if [ "$1" = -B ]; then
    # Drain расходует окно: повторная сверка непосредственно перед apply.
    safe_left=$(fotmob_delivery_safe_left)
    [ "$safe_left" -gt 0 ] || return 1
  fi
  # До checkout bind мог остаться отвязанным оборванной прошлой попыткой.
  barrier_rebind_ignore 'до checkout' || return 1
  before=$BARRIER_MD5
  git -C "$TREE" checkout "$@" || return 1
  # Checkout заменил файл дерева: файловый bind контейнера смотрит на старый inode.
  barrier_rebind_ignore 'checkout-ом' || return 1
  after=$BARRIER_MD5
  [ "$before" = "$after" ] || return 1
  echo "BARRIER: AIRFLOWIGNORE md5 до/после checkout = $after"
}
