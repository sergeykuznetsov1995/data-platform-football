# shellcheck shell=bash
# Загрузчик env-файла контура SoFIFA v2 (Epic #2868, Wave 3) для deploy/sofifa/*.sh.
# Читает KEY=VALUE как docker compose (--env-file): без shell-подстановок, внешние
# одинарные кавычки — литерал, в двойных декодируются только \" и \\, CRLF-хвост
# снимается. Значения становятся переменными оболочки и НЕ экспортируются.
# Принимаются только ключи SOFIFA_* — файл не может подменить PATH, HOME или
# прокси/Trino-переменные.
#
#   ENV_FILE="${SOFIFA_ENV_FILE:-/etc/data-platform/sofifa.env}"
#   . "$(dirname "$0")/env.sh"; sofifa_load_env "$ENV_FILE" || exit 2

sofifa_load_env() {
  local file="$1" line key value
  [ -r "$file" ] || { echo "нет env-файла контура: $file" >&2; return 2; }
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    case "$line" in ''|'#'*) continue ;; esac
    case "$line" in *=*) ;; *) echo "строка без '=' в $file: ${line%%=*}" >&2; return 2 ;; esac
    key=${line%%=*}
    value=${line#*=}
    case "$key" in
      SOFIFA_[A-Z0-9_]*) ;;
      *) echo "недопустимый ключ в $file (ожидаются SOFIFA_*): $key" >&2; return 2 ;;
    esac
    case "$key" in *[!A-Z0-9_]*) echo "недопустимое имя переменной в $file: $key" >&2; return 2 ;; esac
    case "$value" in
      \'*\') value=${value#\'}; value=${value%\'} ;;
      \"*\") value=${value#\"}; value=${value%\"}; value=${value//\\\"/\"}; value=${value//\\\\/\\} ;;
    esac
    unset -v "$key"
    printf -v "$key" '%s' "$value"
  done < "$file"
}

sofifa_deploy_lock_init() {
  [ -n "${SOFIFA_DEPLOY_LOCK:-}" ] && return 0
  [ -n "${SOFIFA_RUNTIME_DIR:-}" ] || { echo "SOFIFA_RUNTIME_DIR не задан — замок выката класть некуда" >&2; return 2; }
  SOFIFA_DEPLOY_LOCK="$SOFIFA_RUNTIME_DIR/deploy.lock"
}

# sofifa_take_deploy_lock <fd> — 0 взят, 1 занят (чужой выкат идёт), 2 поломка.
sofifa_take_deploy_lock() {
  local fd="$1" path dir perm rc
  sofifa_deploy_lock_init || return 2
  path="$SOFIFA_DEPLOY_LOCK"
  dir=$(dirname "$path")
  if [ -L "$dir" ] || [ ! -d "$dir" ]; then
    echo "каталог замка выката не на месте: $dir" >&2; return 2
  fi
  perm=$(stat -c %a "$dir" 2>/dev/null) || { echo "каталог замка выката не читается: $dir" >&2; return 2; }
  case "${perm: -1}" in
    2|3|6|7) echo "каталог замка выката доступен на запись всем: $dir ($perm)" >&2; return 2 ;;
  esac
  if [ -L "$path" ] || { [ -e "$path" ] && [ ! -f "$path" ]; }; then
    echo "на месте замка выката не обычный файл: $path" >&2; return 2
  fi
  eval "exec $fd>>\"\$path\"" 2>/dev/null || { echo "не открывается замок выката: $path" >&2; return 2; }
  flock -n "$fd"; rc=$?
  [ "$rc" = 0 ] && return 0
  [ "$rc" = 1 ] && return 1
  echo "flock отказал кодом $rc — это не конкуренция" >&2
  return 2
}

sofifa_set_env_var() {  # sofifa_set_env_var <file> <key> <value>
  local file="$1" key="$2" value="$3" tmp found=0 line
  [ -f "$file" ] && [ -r "$file" ] && [ -w "$file" ] || { echo "файл не читается/не пишется: $file" >&2; return 2; }
  tmp=$(mktemp "${file}.tmp.XXXXXX") || return 2
  while IFS= read -r line || [ -n "$line" ]; do
    if [[ "$line" == "${key}="* ]]; then
      if ! printf '%s=%s\n' "$key" "$value" >> "$tmp"; then
        rm -f "$tmp"
        return 2
      fi
      found=1
    else
      if ! printf '%s\n' "$line" >> "$tmp"; then
        rm -f "$tmp"
        return 2
      fi
    fi
  done < "$file"
  if [ "$found" != "1" ]; then
    rm -f "$tmp"
    echo "в $file нет строки $key=" >&2
    return 2
  fi
  # Rewrite in place to preserve file mode (e.g. 0600) and ownership.
  if ! cat "$tmp" > "$file"; then
    rm -f "$tmp"
    return 2
  fi
  rm -f "$tmp"
}

# Все bind-монты контейнера из каталога релизов ведут в дерево <дерево>, и их не меньше <минимум>.
# Печатает 1 / 0; X — docker inspect не ответил.
sofifa_mounts_in() {  # sofifa_mounts_in <контейнер> <каталог релизов> <дерево> <минимум>
  local out
  out=$(timeout -k 5 30 docker inspect -f '{{range .Mounts}}{{if eq .Type "bind"}}{{println .Source}}{{end}}{{end}}' "$1" 2>/dev/null) \
    || { echo X; return 0; }
  printf '%s\n' "$out" | awk -v root="$2/" -v new="$3" -v min="$4" '
    index($0,root)==1 { t++; if ($0!=new && index($0,new"/")!=1) b++ }
    END { print (t>=min && b==0) ? 1 : 0 }'
}

# Проверка Zero-Proxy и Zero-Trino инвариантов в окружении контейнера.
# Печатает 1 (чисто), 0 (найдена запрещённая переменная + список имён в stderr), X (сбой inspect).
sofifa_clean_env_ok() {  # sofifa_clean_env_ok <контейнер>
  local out bad
  out=$(timeout -k 5 30 docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null) \
    || { echo X; return 0; }
  bad=$(printf '%s\n' "$out" | awk -F= '
    NF==0 { next }
    {
      k = $1
      kl = tolower(k)
      if (kl != "no_proxy" &&
          (kl ~ /(^|_)proxy($|_)/ || kl ~ /^flaresolverr/ || kl ~ /^trino_/)) {
        print k
      }
    }' | sort -u)
  if [ -n "$bad" ]; then
    echo "forbidden proxy/trino env vars in $1: $(printf '%s' "$bad" | tr '\n' ' ')" >&2
    echo 0
    return 0
  fi
  echo 1
}
