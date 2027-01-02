#!/usr/bin/env bash
# Stage 4 Wave 3 cutover (#2882):
#   Migrate the shared base `data-platform` stack (14 containers), standalone
#   `whoscored-release-registry`, and remaining FBref/shared legacy `/root`
#   directories into the canonical 3-layer layout:
#     - Code / base tree: /opt/data-platform/base-tree (symlink current -> base-tree)
#     - Durable state:    /var/lib/dpf/data-platform/* (active marker file)
#     - Config & pools:   /etc/data-platform/{platform.env,platform-proxys.txt,fbref-949-proxys.txt}
#
#   CRITICAL INVARIANT: `/opt/data-platform/base-tree` is staged byte-for-byte
#   from live `/root/dpf-whoscored-merge` (NOT from origin/master), preserving
#   in-place auto-delivered source files and live Trino/Caddy/JupyterHub configs.
#
# Modes:
#   --check                      Read-only inspection (default)
#   --stage                      Online non-disruptive staging (zero container restarts)
#   --apply-app-layer            Phase 1: recreate registry + 8 app services onto new layout
#   --apply-app-layer-bg         Run --apply-app-layer in detached systemd-run unit
#   --cleanup-app-legacy         Fail-closed archival & removal of 6 app-legacy /root dirs
#   --apply-core-storage         Phase 2: recreate 6 core/storage services when ALL 6 metadbs idle
#   --apply-core-storage-bg      Run --apply-core-storage in detached systemd-run unit
#   --cleanup-base-tree-legacy   Fail-closed archival & removal of /root/dpf-whoscored-merge
#   --rollback <BACKUP_DIR>      Restore backed-up crontab, watchdogs, logrotate, env & app layer
set -euo pipefail

MODE="${1:---check}"
ROLLBACK_DIR="${2:-}"

REPO="${REPO:-/root/data-platform-football}"
WATCHDOG_DIR="${WATCHDOG_DIR:-/root/watchdog}"
STATE_DIR="${STATE_DIR:-$WATCHDOG_DIR/state}"
VARLIB_DPF="${VARLIB_DPF:-/var/lib/dpf}"
ETC_DPF="${ETC_DPF:-/etc/data-platform}"
BACKUP_ROOT="${BACKUP_ROOT:-$VARLIB_DPF/watchdog/backups}"
LOGROTATE_FILE="${LOGROTATE_FILE:-/etc/logrotate.d/dpf-watchdog-varlib}"
PLATFORM_BACKUP_LOCK="${PLATFORM_BACKUP_LOCK:-/root/backups/platform/.backup.lock}"

# Legacy paths
LEGACY_BASE_TREE="${LEGACY_BASE_TREE:-/root/dpf-whoscored-merge}"
# Exact ordered live environment layers (later wins), matching Docker Compose
# com.docker.compose.project.environment_file labels on live data-platform containers.
# Note: /root/a0-window-2026-08-03 was archived during Wave 2a into stage4-wave2a-archive-*.
LEGACY_BASE_ENV_FILES="${LEGACY_BASE_ENV_FILES:-$REPO/.env:/root/.secrets/whoscored-runtime-v2.env:/root/.secrets/whoscored-proxy-v2.env:/root/fbref-949-secrets/acceptance-949-go.env:/var/lib/dpf/watchdog/backups/stage4-wave2a-archive-20261230T175025Z/a0-window-2026-08-03/a0-window.env}"
LEGACY_PLATFORM_PROXY_FILE="${LEGACY_PLATFORM_PROXY_FILE:-$LEGACY_BASE_TREE/proxys.txt}"
LEGACY_WS954_RUNTIME="${LEGACY_WS954_RUNTIME:-/root/whoscored-954-runtime}"
LEGACY_FBREF_RUNTIME="${LEGACY_FBREF_RUNTIME:-/root/fbref-949-runtime}"
LEGACY_FBREF_PROXY_FILE="${LEGACY_FBREF_PROXY_FILE:-$LEGACY_FBREF_RUNTIME/proxys.txt}"
LEGACY_FBREF_SECRETS="${LEGACY_FBREF_SECRETS:-/root/fbref-949-secrets}"
LEGACY_ENGINE29="${LEGACY_ENGINE29:-/root/dpf-whoscored-engine29}"
LEGACY_STACK_RECOVERY="${LEGACY_STACK_RECOVERY:-/root/stack-recovery}"
LEGACY_SS_RUNTIME="${LEGACY_SS_RUNTIME:-/root/sofascore-runtime}"

# Target 3-layer paths
OPT_DP_DIR="${OPT_DP_DIR:-/opt/data-platform}"
NEW_BASE_TREE="${NEW_BASE_TREE:-$OPT_DP_DIR/base-tree}"
DP_CURRENT_LINK="${DP_CURRENT_LINK:-$OPT_DP_DIR/current}"
NEW_DP_STATE="${NEW_DP_STATE:-$VARLIB_DPF/data-platform}"
DP_ACTIVE_MARKER="${DP_ACTIVE_MARKER:-$NEW_DP_STATE/active}"
NEW_REGISTRY_DATA="${NEW_REGISTRY_DATA:-$NEW_DP_STATE/registry-data}"
NEW_GATEWAY_LOGS="${NEW_GATEWAY_LOGS:-$NEW_DP_STATE/logs}"
NEW_GEOIP_DIR="${NEW_GEOIP_DIR:-$NEW_DP_STATE/geoip}"
NEW_GEOIP_FILE="${NEW_GEOIP_FILE:-$NEW_GEOIP_DIR/GeoLite2-City.mmdb}"
NEW_FOTMOB_ADMISSION="${NEW_FOTMOB_ADMISSION:-$NEW_DP_STATE/fotmob-admission}"
NEW_WS_APPROVALS="${NEW_WS_APPROVALS:-$NEW_DP_STATE/whoscored-proxy-approvals}"
NEW_WS_FILTER_STATE="${NEW_WS_FILTER_STATE:-$NEW_DP_STATE/whoscored-proxy-filter-state}"
NEW_WS_POINTERS="${NEW_WS_POINTERS:-$NEW_DP_STATE/whoscored-scheduled-pointers}"
NEW_SS_CANARY_JSON="${NEW_SS_CANARY_JSON:-$VARLIB_DPF/sofascore/artifacts/bf2ea6c81e17ace5e13e95427f25c27a1e67c38217dfbf3ed02c92dc14e8f3fe/proxy_budget_canary.json}"
AIRFLOW_LOGS_HOST_DIR_VAL="${AIRFLOW_LOGS_HOST_DIR_VAL:-$REPO/logs}"
SEAWEEDFS_S3_CONFIG_VAL="${SEAWEEDFS_S3_CONFIG_VAL:-$REPO/configs/seaweedfs/s3.config.json}"

NEW_PLATFORM_ENV="${NEW_PLATFORM_ENV:-$ETC_DPF/platform.env}"
NEW_PLATFORM_PROXY_FILE="${NEW_PLATFORM_PROXY_FILE:-$ETC_DPF/platform-proxys.txt}"
NEW_FBREF_PROXY_FILE="${NEW_FBREF_PROXY_FILE:-$ETC_DPF/fbref-949-proxys.txt}"
NEW_FBREF_SECRETS_DIR="${NEW_FBREF_SECRETS_DIR:-$ETC_DPF/fbref-949-secrets}"

OVERRIDE_FILE="${OVERRIDE_FILE:-$REPO/deploy/data_platform/prod.override.yaml}"
REGISTRY_COMPOSE_FILE="${REGISTRY_COMPOSE_FILE:-$REPO/deploy/data_platform/whoscored-release-registry.compose.yaml}"
PARITY_SCRIPT="${PARITY_SCRIPT:-$REPO/deploy/data_platform/verify_live_parity.py}"
REGISTRY_NAME="${REGISTRY_NAME:-whoscored-release-registry}"

APP_SERVICES=(
  flaresolverr
  proxy_filter
  fbref_proxy_filter
  airflow-webserver
  airflow-scheduler
  keycloak
  jupyterhub
  caddy
)

CORE_SERVICES=(
  postgres
  seaweedfs
  seaweedfs-s3
  seaweedfs-s3-proxy
  lakekeeper
  trino
)

ALL_METADBS=(
  postgres
  sofascore-airflow-metadb
  fotmob-airflow-metadb
  whoscored-airflow-metadb
  transfermarkt-airflow-metadb
  espn-live-airflow-metadb-1
)

ONESHOT_UNITS=(
  dpf-identity-daily.service
  dpf-sofifa-collect.service
)

SHARED_MIN_MARGIN="${SHARED_MIN_MARGIN:-900}"
CORE_DRAIN_WAIT="${CORE_DRAIN_WAIT:-1800}"
CORE_DRAIN_SLEEP="${CORE_DRAIN_SLEEP:-15}"
HEALTH_WAIT_SECONDS="${HEALTH_WAIT_SECONDS:-300}"
METADB_TIMEOUT="${METADB_TIMEOUT:-30}"
WAVE3_APP_BG_UNIT="${WAVE3_APP_BG_UNIT:-dpf-wave3-app}"
WAVE3_APP_BG_LOG="${WAVE3_APP_BG_LOG:-$VARLIB_DPF/watchdog/stage4_wave3_app.log}"
WAVE3_CORE_BG_UNIT="${WAVE3_CORE_BG_UNIT:-dpf-wave3-core}"
WAVE3_CORE_BG_LOG="${WAVE3_CORE_BG_LOG:-$VARLIB_DPF/watchdog/stage4_wave3_core.log}"
SHARED_DRIVER_RE='run_(clubelo|understat|fbref|fotmob|sofascore|transfermarkt|whoscored)_scrape[r]|run_fbre[f]|run_(clubelo|understat)_backfil[l]'

expected_pids_for() {
  case "$1" in
    trino|flaresolverr) echo "8192" ;;
    *) echo "4096" ;;
  esac
}

atomic_install() {
  local src="$1" dst="$2" mode="$3"
  local tmp
  mkdir -p "$(dirname "$dst")"
  tmp="${dst}.tmp.$$"
  cp "$src" "$tmp"
  chmod "$mode" "$tmp"
  mv -f "$tmp" "$dst"
}

atomic_write() {
  local dst="$1" mode="$2"
  local tmp
  mkdir -p "$(dirname "$dst")"
  tmp="${dst}.tmp.$$"
  cat > "$tmp"
  chmod "$mode" "$tmp"
  mv -f "$tmp" "$dst"
}

atomic_symlink() {
  local target="$1" link_path="$2" tmp
  mkdir -p "$(dirname "$link_path")"
  tmp="$(dirname "$link_path")/.$(basename "$link_path").tmp.$$"
  ln -sfn "$target" "$tmp"
  mv -Tf "$tmp" "$link_path"
}

set_env_key() {
  local file="$1" key="$2" value="$3"
  python3 - "$file" "$key" "$value" <<'PY'
import os
import stat
import sys
import tempfile

path, key, value = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path, "r", encoding="utf-8") as fh:
    lines = fh.read().splitlines(keepends=True)
prefix = key + "="
found = False
out = []
for line in lines:
    if line.startswith(prefix):
        eol = "\n" if line.endswith("\n") else ""
        out.append(f"{key}={value}{eol}")
        found = True
    else:
        out.append(line)
if not found:
    if out and not out[-1].endswith("\n"):
        out[-1] += "\n"
    out.append(f"{key}={value}\n")
dir_name = os.path.dirname(os.path.abspath(path))
fd, tmp = tempfile.mkstemp(prefix=".envupd-", dir=dir_name)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.writelines(out)
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp, stat.S_IRUSR | stat.S_IWUSR)
    os.replace(tmp, path)
finally:
    if os.path.exists(tmp):
        os.unlink(tmp)
PY
}

merge_env_files() {
  local dst="$1" spec="$2" compose_spec="${3:-}" legacy_spec="${4:-}"
  python3 - "$dst" "$spec" "$compose_spec" "$legacy_spec" <<'PY'
import os
import re
import stat
import sys
import tempfile

dst, spec, compose_spec, legacy_spec = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
files = [p for p in spec.split(":") if p]
if not files:
    raise SystemExit("ERROR: LEGACY_BASE_ENV_FILES is empty")
for path in files:
    if not os.path.isfile(path):
        raise SystemExit(f"ERROR: required legacy env layer missing: {path}")

referenced_keys: set[str] | None = None
compose_files = [p for p in compose_spec.split(":") if p and os.path.isfile(p)]
legacy_prefixes = [p for p in legacy_spec.split(":") if p]
if compose_files and legacy_prefixes:
    referenced_keys = set()
    INTERP_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)")
    BARE_MAP_RE = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*:\s*(?:#.*)?$")
    BARE_LIST_RE = re.compile(r"^\s*-\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:#.*)?$")
    for cpath in compose_files:
        with open(cpath, "r", encoding="utf-8") as fh:
            for raw_line in fh:
                for m in INTERP_RE.finditer(raw_line):
                    referenced_keys.add(m.group(1))
                bm = BARE_MAP_RE.match(raw_line)
                if bm:
                    referenced_keys.add(bm.group(1))
                bl = BARE_LIST_RE.match(raw_line)
                if bl:
                    referenced_keys.add(bl.group(1))

KEY_RE = re.compile(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
order: list[str] = []
values: dict[str, str] = {}
for path in files:
    with open(path, "r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = raw_line.rstrip("\r\n")
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            m = KEY_RE.match(line)
            if not m:
                continue
            key, val = m.group(1), m.group(2)
            if key not in values:
                order.append(key)
            values[key] = val

dropped_keys: list[str] = []
final_order: list[str] = []
for key in order:
    val = values[key]
    if (
        referenced_keys is not None
        and key not in referenced_keys
        and any(prefix in val for prefix in legacy_prefixes)
    ):
        dropped_keys.append(key)
        continue
    final_order.append(key)

if dropped_keys:
    print(f"dropped unused legacy-path key(s): {', '.join(sorted(dropped_keys))}")

dir_name = os.path.dirname(os.path.abspath(dst))
os.makedirs(dir_name, exist_ok=True)
fd, tmp = tempfile.mkstemp(prefix=".envmrg-", dir=dir_name)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        for key in final_order:
            fh.write(f"{key}={values[key]}\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(tmp, stat.S_IRUSR | stat.S_IWUSR)
    os.replace(tmp, dst)
finally:
    if os.path.exists(tmp):
        os.unlink(tmp)
PY
}

env_active_references() {
  local file="$1"
  shift
  local active rc=0
  active=$(grep -Ev '^[[:space:]]*(#|$)' "$file") || rc=$?
  if [ "$rc" -eq 1 ]; then
    return 1
  elif [ "$rc" -ne 0 ]; then
    echo "ERROR: failed scanning $file (grep rc=$rc)" >&2
    return 2
  fi
  local -a args=()
  local pat
  for pat in "$@"; do
    args+=(-e "$pat")
  done
  rc=0
  grep -F "${args[@]}" <<< "$active" >/dev/null || rc=$?
  return "$rc"
}

render_logrotate() {
  cat <<'EOF'
/var/lib/dpf/watchdog/*.log
/var/lib/dpf/sofascore/pipeline-watchdog/watchdog.log
/var/lib/dpf/clubelo/deliveries/*.log
/var/lib/dpf/understat/deliveries/*.log
/var/lib/dpf/whoscored/deliveries/*.log
/var/lib/dpf/transfermarkt/deploy.log
/var/lib/dpf/transfermarkt/rotate_state.log
/var/lib/dpf/transfermarkt/auto-deliver/*.log
/var/lib/dpf/sofascore/all-men/deploy.log
/var/lib/dpf/sofascore/auto-deliver/*.log
/var/lib/dpf/fotmob/history-backfill/logs/*.log {
    daily
    rotate 7
    maxsize 50M
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
}
EOF
}

read_container_wd() {
  docker inspect "$1" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true
}

read_container_mount() {
  local container="$1" dest="$2"
  docker inspect "$container" \
    --format "{{range .Mounts}}{{if eq .Destination \"$dest\"}}{{.Source}}{{end}}{{end}}" 2>/dev/null || true
}

read_container_pids() {
  docker inspect "$1" --format '{{.HostConfig.PidsLimit}}' 2>/dev/null || true
}

read_container_health() {
  docker inspect "$1" --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' 2>/dev/null || true
}

file_status() {
  local p="$1"
  if [ -e "$p" ]; then
    echo "present($(stat -c %a "$p" 2>/dev/null || echo ?))"
  else
    echo "absent"
  fi
}

check_repo_clean() {
  local dirty
  dirty=$(git -C "$REPO" status --porcelain --untracked-files=no)
  if [ -n "$dirty" ]; then
    echo "ERROR: $REPO has tracked local modifications" >&2
    exit 1
  fi
}

sync_tree_live() {
  local src="$1" dst="$2" mode="$3" exclude_top="${4:-}"
  python3 - "$src" "$dst" "$mode" "$exclude_top" <<'PY'
import os
import re
import shutil
import stat
import sys

src_root, dst_root, mode, exclude_raw = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
if mode not in {"skip_existing", "update_changed", "update_and_prune"}:
    raise SystemExit(f"ERROR: invalid sync_tree_live mode: {mode}")

exclude_top = {item.strip() for item in exclude_raw.split(",") if item.strip()}
pid = os.getpid()
seq = 0
_TRANSIENT_RE = re.compile(r"\.tmp(?:[-._0-9]|$)")


def is_transient(name: str) -> bool:
    return bool(_TRANSIENT_RE.search(name)) or name.endswith("~") or name.startswith(".w3sync-")


def is_excluded_top(name: str) -> bool:
    if name in exclude_top:
        return True
    for pat in exclude_top:
        if pat.endswith("*") and name.startswith(pat[:-1]):
            return True
    return False


def safe_chown(path: str, uid: int, gid: int, *, follow_symlinks: bool = True) -> None:
    try:
        os.chown(path, uid, gid, follow_symlinks=follow_symlinks)
    except OSError:
        pass


def copy_file_atomic(src_path: str, dst_path: str) -> None:
    global seq
    seq += 1
    parent = os.path.dirname(dst_path)
    tmp_path = os.path.join(parent, f".w3sync-{pid}-{seq}")
    try:
        with open(src_path, "rb") as rf, open(tmp_path, "wb") as wf:
            shutil.copyfileobj(rf, wf, length=1024 * 1024)
            rf_st = os.fstat(rf.fileno())
        safe_chown(tmp_path, rf_st.st_uid, rf_st.st_gid)
        os.chmod(tmp_path, stat.S_IMODE(rf_st.st_mode))
        os.utime(tmp_path, ns=(rf_st.st_atime_ns, rf_st.st_mtime_ns))
        os.replace(tmp_path, dst_path)
    except FileNotFoundError:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def sync_dir(src_dir: str, dst_dir: str, *, at_root: bool) -> None:
    os.makedirs(dst_dir, exist_ok=True)
    try:
        src_dir_st = os.lstat(src_dir)
    except FileNotFoundError:
        return
    try:
        entries = list(os.scandir(src_dir))
    except FileNotFoundError:
        return

    seen: set[str] = set()
    for entry in entries:
        name = entry.name
        if is_transient(name):
            continue
        if at_root and is_excluded_top(name):
            continue
        src_path = os.path.join(src_dir, name)
        dst_path = os.path.join(dst_dir, name)
        try:
            st = os.lstat(src_path)
        except FileNotFoundError:
            continue

        if stat.S_ISDIR(st.st_mode):
            seen.add(name)
            sync_dir(src_path, dst_path, at_root=False)
        elif stat.S_ISLNK(st.st_mode):
            seen.add(name)
            try:
                target = os.readlink(src_path)
            except FileNotFoundError:
                continue
            try:
                dst_st = os.lstat(dst_path)
                if mode == "skip_existing":
                    continue
                if stat.S_ISLNK(dst_st.st_mode) and os.readlink(dst_path) == target:
                    continue
                if stat.S_ISDIR(dst_st.st_mode):
                    shutil.rmtree(dst_path)
                else:
                    os.unlink(dst_path)
            except FileNotFoundError:
                pass
            global seq
            seq += 1
            tmp_link = os.path.join(dst_dir, f".w3sync-{pid}-{seq}")
            try:
                os.symlink(target, tmp_link)
                safe_chown(tmp_link, st.st_uid, st.st_gid, follow_symlinks=False)
                os.replace(tmp_link, dst_path)
            except BaseException:
                try:
                    os.unlink(tmp_link)
                except OSError:
                    pass
                raise
        elif stat.S_ISREG(st.st_mode):
            seen.add(name)
            need_copy = True
            try:
                dst_st = os.lstat(dst_path)
                if mode == "skip_existing":
                    need_copy = False
                elif stat.S_ISREG(dst_st.st_mode) and (
                    dst_st.st_size == st.st_size and dst_st.st_mtime_ns == st.st_mtime_ns
                ):
                    need_copy = False
                elif stat.S_ISDIR(dst_st.st_mode):
                    shutil.rmtree(dst_path)
            except FileNotFoundError:
                pass
            if need_copy:
                copy_file_atomic(src_path, dst_path)

    if mode == "update_and_prune":
        for dst_entry in list(os.scandir(dst_dir)):
            dname = dst_entry.name
            if at_root and is_excluded_top(dname):
                continue
            if is_transient(dname) or (dname not in seen and not dname.endswith(".lock")):
                dpath = os.path.join(dst_dir, dname)
                try:
                    dst_st = os.lstat(dpath)
                    if stat.S_ISDIR(dst_st.st_mode) and not stat.S_ISLNK(dst_st.st_mode):
                        shutil.rmtree(dpath)
                    else:
                        os.unlink(dpath)
                except FileNotFoundError:
                    pass

    try:
        os.chmod(dst_dir, stat.S_IMODE(src_dir_st.st_mode))
    except OSError:
        pass
    safe_chown(dst_dir, src_dir_st.st_uid, src_dir_st.st_gid)


sync_dir(src_root, dst_root, at_root=True)
PY
}

verify_base_tree_parity() {
  local src="$1" dst="$2"
  python3 - "$src" "$dst" <<'PY'
import hashlib
import os
import re
import stat
import sys

src_root, dst_root = sys.argv[1], sys.argv[2]
_TRANSIENT_RE = re.compile(r"\.tmp(?:[-._0-9]|$)")
SUBDIRS = ("dags", "scrapers", "scripts", "configs", "docker", "transform")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def should_skip(name: str) -> bool:
    return (
        name == "__pycache__"
        or name.endswith((".pyc", ".pyo", "~"))
        or bool(_TRANSIENT_RE.search(name))
        or name.startswith(".w3sync-")
    )


def snapshot(root: str) -> dict[str, str]:
    out: dict[str, str] = {}
    compose_path = os.path.join(root, "compose.yaml")
    if not os.path.isfile(compose_path):
        raise SystemExit(f"ERROR: missing {compose_path}")
    out["compose.yaml"] = sha256_file(compose_path)
    for sub in SUBDIRS:
        base = os.path.join(root, sub)
        if not os.path.isdir(base):
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = sorted(d for d in dirnames if not should_skip(d))
            for fn in sorted(filenames):
                if should_skip(fn):
                    continue
                fp = os.path.join(dirpath, fn)
                rel = os.path.relpath(fp, root)
                st = os.lstat(fp)
                if stat.S_ISLNK(st.st_mode):
                    out[rel] = "symlink:" + os.readlink(fp)
                elif stat.S_ISREG(st.st_mode):
                    out[rel] = sha256_file(fp)
    return out


left = snapshot(src_root)
right = snapshot(dst_root)
if left != right:
    only_left = sorted(set(left) - set(right))[:10]
    only_right = sorted(set(right) - set(left))[:10]
    diff_hash = sorted(k for k in set(left) & set(right) if left[k] != right[k])[:10]
    raise SystemExit(
        f"ERROR: base-tree parity mismatch only_src={only_left} only_dst={only_right} diff={diff_hash}"
    )
print(f"BASE_TREE_PARITY_OK files={len(left)}")
PY
}

query_metadb_busy() {
  local db="$1" out rc
  set +e
  out=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$db" psql -U airflow -d airflow -At -c "SELECT (SELECT count(*) FROM dag_run WHERE state IN ('running','queued')) + (SELECT count(*) FROM task_instance WHERE state IN ('running','queued','restarting'));" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$out" =~ ^[0-9]+$ ]]; then
    echo "err"
    return 1
  fi
  echo "$out"
}

query_shared_next_run_margin() {
  local out rc now_ts left
  set +e
  out=$(timeout -k 5 "$METADB_TIMEOUT" docker exec postgres psql -U airflow -d airflow -At -c "SELECT coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) FROM dag WHERE NOT is_paused;" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || [[ ! "$out" =~ ^[0-9]+$ ]]; then
    echo "ERROR: refusing cutover — shared next_dagrun query failed (rc=$rc, out=${out:-empty})" >&2
    return 1
  fi
  if [ "$out" != "0" ]; then
    now_ts=$(date -u +%s)
    left=$(( out - now_ts ))
    if [ "$left" -lt "$SHARED_MIN_MARGIN" ]; then
      echo "ERROR: refusing cutover — next shared scheduled DAG run in ${left}s (< ${SHARED_MIN_MARGIN}s)" >&2
      return 1
    fi
  fi
  return 0
}

wait_container_healthy() {
  local name="$1" want_pids="$2" deadline status pids
  deadline=$(( $(date -u +%s) + HEALTH_WAIT_SECONDS ))
  while :; do
    status=$(read_container_health "$name")
    pids=$(read_container_pids "$name")
    if [ "$status" = "healthy" ]; then
      if [ -n "$want_pids" ] && [ "$pids" != "$want_pids" ]; then
        echo "ERROR: $name healthy but PidsLimit=${pids:-none} (expected $want_pids)" >&2
        return 1
      fi
      echo "[$(date -u +%FT%TZ)] OK $name health=$status pids=${pids:-none}"
      return 0
    fi
    if [ "$status" = "unhealthy" ] || [ "$status" = "exited" ] || [ "$status" = "dead" ]; then
      echo "ERROR: $name entered bad state: $status" >&2
      return 1
    fi
    if [ "$(date -u +%s)" -ge "$deadline" ]; then
      echo "ERROR: timed out waiting for $name healthy (last=$status pids=$pids)" >&2
      return 1
    fi
    sleep 5
  done
}

check_all_containers_no_legacy_refs() {
  local all_ids rc inspect_out bad_refs
  local -a grep_args=()
  local pat
  for pat in "$@"; do
    grep_args+=(-e "$pat")
  done
  set +e
  all_ids=$(docker ps -a -q 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing cleanup — docker ps failed (rc=$rc)" >&2
    exit 1
  fi
  if [ -z "$all_ids" ]; then
    return 0
  fi
  set +e
  # shellcheck disable=SC2086
  inspect_out=$(docker inspect --format '{{.Name}} wd={{index .Config.Labels "com.docker.compose.project.working_dir"}} cf={{index .Config.Labels "com.docker.compose.project.config_files"}} envf={{index .Config.Labels "com.docker.compose.project.environment_file"}} mounts={{range .Mounts}}{{.Source}} {{end}}' $all_ids 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing cleanup — docker inspect failed (rc=$rc)" >&2
    exit 1
  fi
  set +e
  bad_refs=$(grep -F "${grep_args[@]}" <<< "$inspect_out")
  rc=$?
  set -e
  if [ "$rc" -eq 0 ] && [ -n "$bad_refs" ]; then
    echo "ERROR: refusing cleanup — container(s) still reference legacy paths: $bad_refs" >&2
    exit 1
  elif [ "$rc" -ne 1 ]; then
    echo "ERROR: refusing cleanup — grep failed while checking legacy refs (rc=$rc)" >&2
    exit 1
  fi
}

rewrite_crontab_wave3() {
  python3 -c '
import re
import sys

new_tree = sys.argv[1]
raw = sys.stdin.read()
lines = raw.splitlines(keepends=True)
targets = (
    "/usr/local/libexec/understat/auto_deliver.sh",
    "/usr/local/libexec/clubelo/auto_deliver.sh",
)
out = []
for line in lines:
    stripped = line.lstrip()
    if stripped.startswith("#") or not any(t in line for t in targets):
        out.append(line)
        continue
    updated = line
    for t in targets:
        if t in updated:
            prefix, sep, suffix = updated.partition(t)
            if re.search(r"(^|\s)TREE=\S+", prefix):
                prefix = re.sub(r"(^|\s)TREE=\S+", rf"\1TREE={new_tree}", prefix, count=1)
                updated = prefix + sep + suffix
            else:
                updated = prefix + f"TREE={new_tree} " + sep + suffix
    out.append(updated)
sys.stdout.write("".join(out))
' "$NEW_BASE_TREE"
}

sync_watchdog_and_logrotate() {
  local bk="$1" f
  for f in status_page.py platform_backup.sh worktree_janitor.py; do
    if [ -f "$WATCHDOG_DIR/$f" ]; then
      cp -a "$WATCHDOG_DIR/$f" "$bk/$f.before"
    fi
    if [ -f "$REPO/deploy/watchdog/$f" ]; then
      atomic_install "$REPO/deploy/watchdog/$f" "$WATCHDOG_DIR/$f" 0755
    fi
  done
  [ -f "$LOGROTATE_FILE" ] && cp -a "$LOGROTATE_FILE" "$bk/dpf-watchdog-varlib.before"
  render_logrotate | atomic_write "$LOGROTATE_FILE" 0644
  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
}

stage_files() {
  local src_sub dst_sub mode_val
  if [ ! -d "$LEGACY_BASE_TREE" ] || [ ! -f "$LEGACY_BASE_TREE/compose.yaml" ]; then
    echo "ERROR: legacy base tree missing or incomplete: $LEGACY_BASE_TREE" >&2
    exit 1
  fi
  local env_item
  IFS=':' read -r -a _env_layers <<< "$LEGACY_BASE_ENV_FILES"
  if [ "${#_env_layers[@]}" -eq 0 ]; then
    echo "ERROR: LEGACY_BASE_ENV_FILES is empty" >&2
    exit 1
  fi
  for env_item in "${_env_layers[@]}"; do
    if [ ! -f "$env_item" ]; then
      echo "ERROR: legacy platform env layer missing: $env_item" >&2
      exit 1
    fi
  done
  if [ ! -f "$LEGACY_PLATFORM_PROXY_FILE" ]; then
    echo "ERROR: legacy platform proxy file missing: $LEGACY_PLATFORM_PROXY_FILE" >&2
    exit 1
  fi
  if [ ! -f "$LEGACY_FBREF_PROXY_FILE" ]; then
    echo "ERROR: legacy fbref proxy file missing: $LEGACY_FBREF_PROXY_FILE" >&2
    exit 1
  fi

  mkdir -p "$OPT_DP_DIR" "$NEW_BASE_TREE" "$NEW_DP_STATE" "$NEW_REGISTRY_DATA" \
    "$NEW_GATEWAY_LOGS" "$NEW_GEOIP_DIR" "$NEW_FOTMOB_ADMISSION" \
    "$NEW_WS_APPROVALS" "$NEW_WS_FILTER_STATE" "$NEW_WS_POINTERS" "$ETC_DPF"

  echo "[$(date -u +%FT%TZ)] syncing base-tree: $LEGACY_BASE_TREE -> $NEW_BASE_TREE"
  sync_tree_live "$LEGACY_BASE_TREE" "$NEW_BASE_TREE" "update_and_prune" ".git,logs,.env*,proxys*.txt*"
  verify_base_tree_parity "$LEGACY_BASE_TREE" "$NEW_BASE_TREE"

  if [ -d "$LEGACY_WS954_RUNTIME/registry-data" ]; then
    echo "[$(date -u +%FT%TZ)] syncing registry-data"
    sync_tree_live "$LEGACY_WS954_RUNTIME/registry-data" "$NEW_REGISTRY_DATA" "update_changed"
  fi

  if [ -d "$LEGACY_BASE_TREE/logs" ]; then
    echo "[$(date -u +%FT%TZ)] syncing shared gateway logs"
    sync_tree_live "$LEGACY_BASE_TREE/logs" "$NEW_GATEWAY_LOGS" "update_changed"
    chown -R 50000:0 "$NEW_GATEWAY_LOGS" 2>/dev/null || true
    chmod 0770 "$NEW_GATEWAY_LOGS" 2>/dev/null || true
  fi

  if [ -f "$LEGACY_WS954_RUNTIME/deploy-949/GeoLite2-City.mmdb" ]; then
    atomic_install "$LEGACY_WS954_RUNTIME/deploy-949/GeoLite2-City.mmdb" "$NEW_GEOIP_FILE" 0444
    chown 0:0 "$NEW_GEOIP_FILE" 2>/dev/null || true
  elif [ ! -f "$NEW_GEOIP_FILE" ]; then
    echo "ERROR: GeoLite2-City.mmdb not found in legacy or target" >&2
    exit 1
  fi

  for pair in \
    "$LEGACY_WS954_RUNTIME/fotmob-admission:$NEW_FOTMOB_ADMISSION:0755" \
    "$LEGACY_WS954_RUNTIME/proxy-approvals:$NEW_WS_APPROVALS:0750" \
    "$LEGACY_WS954_RUNTIME/proxy-filter-state:$NEW_WS_FILTER_STATE:0770" \
    "$LEGACY_WS954_RUNTIME/scheduled-pointers:$NEW_WS_POINTERS:0755"; do
    IFS=':' read -r src_sub dst_sub mode_val <<< "$pair"
    mkdir -p "$dst_sub"
    if [ -d "$src_sub" ]; then
      sync_tree_live "$src_sub" "$dst_sub" "update_changed"
    fi
    chmod "$mode_val" "$dst_sub" 2>/dev/null || true
    chown 0:0 "$dst_sub" 2>/dev/null || true
  done

  atomic_install "$LEGACY_PLATFORM_PROXY_FILE" "$NEW_PLATFORM_PROXY_FILE" 0640
  atomic_install "$LEGACY_FBREF_PROXY_FILE" "$NEW_FBREF_PROXY_FILE" 0640
  if [ -d "$LEGACY_FBREF_SECRETS" ]; then
    mkdir -p "$NEW_FBREF_SECRETS_DIR"
    sync_tree_live "$LEGACY_FBREF_SECRETS" "$NEW_FBREF_SECRETS_DIR" "update_changed"
    chmod 0700 "$NEW_FBREF_SECRETS_DIR" 2>/dev/null || true
  fi

  if [ ! -f "$NEW_SS_CANARY_JSON" ]; then
    echo "ERROR: staged SofaScore canary artifact missing: $NEW_SS_CANARY_JSON" >&2
    exit 1
  fi

  local compose_spec="$NEW_BASE_TREE/compose.yaml:$OVERRIDE_FILE:$REGISTRY_COMPOSE_FILE"
  local legacy_spec="$LEGACY_BASE_TREE:$LEGACY_WS954_RUNTIME:$LEGACY_FBREF_RUNTIME:$LEGACY_SS_RUNTIME:$LEGACY_FBREF_SECRETS:$LEGACY_ENGINE29:$LEGACY_STACK_RECOVERY"
  merge_env_files "$NEW_PLATFORM_ENV" "$LEGACY_BASE_ENV_FILES" "$compose_spec" "$legacy_spec"
  set_env_key "$NEW_PLATFORM_ENV" "AIRFLOW_LOGS_HOST_DIR" "$AIRFLOW_LOGS_HOST_DIR_VAL"
  set_env_key "$NEW_PLATFORM_ENV" "DPF_GATEWAY_LOGS_HOST_DIR" "$NEW_GATEWAY_LOGS"
  set_env_key "$NEW_PLATFORM_ENV" "PLATFORM_PROXY_FILE_HOST_PATH" "$NEW_FBREF_PROXY_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "FBREF_PROXY_POOL_FILE" "$NEW_PLATFORM_PROXY_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "DPF_WEBSERVER_PROXY_FILE" "$NEW_PLATFORM_PROXY_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_PROXY_HOST_FILE" "$NEW_PLATFORM_PROXY_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "FBREF_CAMOUFOX_GEOIP_DATABASE_HOST_PATH" "$NEW_GEOIP_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_GEOIP_DB_PATH" "$NEW_GEOIP_FILE"
  set_env_key "$NEW_PLATFORM_ENV" "FOTMOB_SHARED_ADMISSION_HOST_DIR" "$NEW_FOTMOB_ADMISSION"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_PROXY_APPROVAL_HOST_DIR" "$NEW_WS_APPROVALS"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_PROXY_FILTER_STATE_HOST_DIR" "$NEW_WS_FILTER_STATE"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_SCHEDULED_PAID_POINTER_HOST_DIR" "$NEW_WS_POINTERS"
  set_env_key "$NEW_PLATFORM_ENV" "SOFASCORE_PROXY_BUDGET_ARTIFACT_HOST" "$NEW_SS_CANARY_JSON"
  set_env_key "$NEW_PLATFORM_ENV" "DPF_SOFASCORE_BUDGET_CANARY_JSON" "$NEW_SS_CANARY_JSON"
  set_env_key "$NEW_PLATFORM_ENV" "WHOSCORED_REGISTRY_DATA_DIR" "$NEW_REGISTRY_DATA"
  set_env_key "$NEW_PLATFORM_ENV" "SEAWEEDFS_S3_CONFIG_FILE" "$SEAWEEDFS_S3_CONFIG_VAL"

  local ref_rc=0
  env_active_references "$NEW_PLATFORM_ENV" \
    "$LEGACY_BASE_TREE" "$LEGACY_WS954_RUNTIME" "$LEGACY_FBREF_RUNTIME" "$LEGACY_SS_RUNTIME" \
    "$LEGACY_FBREF_SECRETS" "$LEGACY_ENGINE29" "$LEGACY_STACK_RECOVERY" \
    || ref_rc=$?
  if [ "$ref_rc" -eq 0 ]; then
    echo "ERROR: $NEW_PLATFORM_ENV still has active reference to a legacy /root path" >&2
    exit 1
  elif [ "$ref_rc" -ne 1 ]; then
    exit 1
  fi

  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ]; then
    dp_compose config --quiet
  fi
}

check_mode() {
  local svc db busy unit
  echo "=== Stage 4 Wave 3 check (read-only) ==="
  echo "REPO=$REPO HEAD=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo missing)"
  echo "DP_CURRENT_LINK=$(readlink "$DP_CURRENT_LINK" 2>/dev/null || echo absent)"
  echo "DP_ACTIVE_MARKER=$(file_status "$DP_ACTIVE_MARKER")"
  echo "NEW_BASE_TREE=$([ -d "$NEW_BASE_TREE" ] && echo present || echo absent)"
  echo "NEW_PLATFORM_ENV=$(file_status "$NEW_PLATFORM_ENV")"
  echo "NEW_PLATFORM_PROXY_FILE=$(file_status "$NEW_PLATFORM_PROXY_FILE")"
  echo "NEW_FBREF_PROXY_FILE=$(file_status "$NEW_FBREF_PROXY_FILE")"
  echo "NEW_REGISTRY_DATA=$([ -d "$NEW_REGISTRY_DATA" ] && echo present || echo absent)"
  echo "NEW_GATEWAY_LOGS=$([ -d "$NEW_GATEWAY_LOGS" ] && echo present || echo absent)"
  echo "NEW_SS_CANARY_JSON=$(file_status "$NEW_SS_CANARY_JSON")"
  echo "LEGACY_BASE_TREE=$([ -d "$LEGACY_BASE_TREE" ] && echo present || echo absent)"
  echo "LEGACY_WS954_RUNTIME=$([ -d "$LEGACY_WS954_RUNTIME" ] && echo present || echo absent)"
  echo "LEGACY_FBREF_RUNTIME=$([ -d "$LEGACY_FBREF_RUNTIME" ] && echo present || echo absent)"
  echo "LEGACY_FBREF_SECRETS=$([ -d "$LEGACY_FBREF_SECRETS" ] && echo present || echo absent)"
  echo "LEGACY_ENGINE29=$([ -d "$LEGACY_ENGINE29" ] && echo present || echo absent)"
  echo "LEGACY_STACK_RECOVERY=$([ -d "$LEGACY_STACK_RECOVERY" ] && echo present || echo absent)"
  echo "LEGACY_SS_RUNTIME=$([ -d "$LEGACY_SS_RUNTIME" ] && echo present || echo absent)"
  echo "REGISTRY health=$(read_container_health "$REGISTRY_NAME") pids=$(read_container_pids "$REGISTRY_NAME") mount=$(read_container_mount "$REGISTRY_NAME" /var/lib/registry)"
  for svc in "${APP_SERVICES[@]}" "${CORE_SERVICES[@]}"; do
    echo "SVC $svc health=$(read_container_health "$svc") pids=$(read_container_pids "$svc") wd=$(read_container_wd "$svc")"
  done
  for db in "${ALL_METADBS[@]}"; do
    busy=$(query_metadb_busy "$db" || true)
    echo "METADB $db active=$busy"
  done
  for unit in "${ONESHOT_UNITS[@]}"; do
    echo "UNIT $unit state=$(systemctl is-active "$unit" 2>/dev/null || echo inactive)"
  done
  echo "CRONTAB_DELIVER_LINES:"
  (crontab -l 2>/dev/null || true) | grep -E "libexec/(understat|clubelo)/auto_deliver" || echo "  (none)"
  echo "CHECK_RESULT=OK"
}

stage_mode() {
  check_repo_clean
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/stage4-wave3.lock"
  flock -n 9 || { echo "ERROR: stage4-wave3.lock is already held" >&2; exit 1; }

  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ] && [ ! -e "$DP_CURRENT_LINK" ]; then
    python3 "$PARITY_SCRIPT" --base-dir "$LEGACY_BASE_TREE" --override "$OVERRIDE_FILE" --layout legacy
  fi
  stage_files
  echo "STAGE_RESULT=OK"
}

dp_compose() {
  docker compose -p data-platform \
    --project-directory "$NEW_BASE_TREE" \
    --env-file "$NEW_PLATFORM_ENV" \
    -f "$NEW_BASE_TREE/compose.yaml" \
    -f "$OVERRIDE_FILE" \
    "$@"
}

query_import_error_files() {
  local out rc
  set +e
  out=$(timeout -k 5 "$METADB_TIMEOUT" docker exec postgres psql -U airflow -d airflow -At -c "SELECT COALESCE(string_agg(filename, E'\n' ORDER BY filename), '') FROM import_error;" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: failed to query import_error from postgres (rc=$rc)" >&2
    return 1
  fi
  printf '%s' "$out"
}

check_import_error_baseline() {
  local before_file="$1" after_file="$2"
  python3 - "$before_file" "$after_file" <<'PY'
import sys

def load_set(path: str) -> set[str]:
    with open(path, "r", encoding="utf-8") as fh:
        return {line.strip() for line in fh if line.strip()}

before = load_set(sys.argv[1])
after = load_set(sys.argv[2])
added = sorted(after - before)
if added:
    raise SystemExit(
        f"ERROR: new import_error(s) after Wave 3 app-layer cutover: {', '.join(added)}"
    )
print(f"OK import_error baseline preserved (before={len(before)} after={len(after)})")
PY
}

check_no_shared_drivers() {
  local pids rc=0
  pids=$(pgrep -f "$SHARED_DRIVER_RE" 2>/dev/null) || rc=$?
  if [ "$rc" -eq 1 ]; then
    return 0
  elif [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing app-layer cutover — pgrep failed (rc=$rc)" >&2
    return 1
  fi
  python3 - "$$" "$LEGACY_BASE_TREE" "$NEW_BASE_TREE" "${PROC_ROOT_OVERRIDE:-/proc}" "$pids" <<'PY'
import os
import re
import subprocess
import sys

self_pid = sys.argv[1]
legacy_root = os.path.normpath(sys.argv[2])
new_root = os.path.normpath(sys.argv[3])
proc_root = sys.argv[4]
raw_pids = sys.argv[5].split()

DOCKER_RE = re.compile(r"(?:^|/)(?:docker-([0-9a-f]{64})\.scope|docker/([0-9a-f]{64}))(?:/|$)")
protected_roots = [
    os.path.normpath(os.path.join(root, sub))
    for root in (legacy_root, new_root)
    for sub in ("dags", "scrapers", "scripts")
]


def overlaps(a: str, b: str) -> bool:
    a_n = os.path.normpath(a)
    b_n = os.path.normpath(b)
    return a_n == b_n or a_n.startswith(b_n + "/") or b_n.startswith(a_n + "/")


def extract_cid(cgroup_text: str) -> str | None:
    cids = set()
    for line in cgroup_text.splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            return None
        m = DOCKER_RE.search(parts[2])
        if m:
            cids.add(m.group(1) or m.group(2))
    return next(iter(cids)) if len(cids) == 1 else None


my_pid = str(os.getpid())
exempt = 0
for pid in sorted(set(raw_pids)):
    if pid in (self_pid, my_pid) or not pid.isdigit():
        continue
    cg_path = os.path.join(proc_root, pid, "cgroup")
    try:
        with open(cg_path, "r", encoding="utf-8") as fh:
            cg_text = fh.read()
    except FileNotFoundError:
        continue
    except OSError:
        raise SystemExit(
            f"ERROR: refusing app-layer cutover — unreadable cgroup for driver pid={pid}"
        )

    cid = extract_cid(cg_text)
    if not cid:
        raise SystemExit(
            f"ERROR: refusing app-layer cutover — active shared scraper driver process found (pid={pid})"
        )

    proc = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            '{{index .Config.Labels "com.docker.compose.project"}}|{{range .Mounts}}{{.Source}} {{end}}',
            cid,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise SystemExit(
            f"ERROR: refusing app-layer cutover — cannot inspect container for driver pid={pid}"
        )
    project, _, mounts_raw = proc.stdout.strip().partition("|")
    mounts = [m for m in mounts_raw.split() if m]
    if (
        not project
        or project == "data-platform"
        or any(overlaps(src, prot) for src in mounts for prot in protected_roots)
    ):
        raise SystemExit(
            f"ERROR: refusing app-layer cutover — active shared scraper driver process found (pid={pid}, project={project or 'unknown'})"
        )
    exempt += 1

if exempt:
    print(f"OK exempted {exempt} isolated container scraper PID(s)")
PY
}

recreate_registry_container() {
  local data_dir="$1" existing_proj=""
  WHOSCORED_REGISTRY_DATA_DIR="$data_dir" \
    docker compose -p whoscored-registry -f "$REGISTRY_COMPOSE_FILE" config --quiet
  if ! docker image inspect registry:2.8.3 >/dev/null 2>&1; then
    echo "ERROR: refusing registry cutover — local image registry:2.8.3 is missing" >&2
    exit 1
  fi
  if existing_proj=$(docker inspect "$REGISTRY_NAME" --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null); then
    if [ "$existing_proj" != "whoscored-registry" ]; then
      echo "[$(date -u +%FT%TZ)] adopting non-Compose container $REGISTRY_NAME (prev_project=${existing_proj:-none})"
      docker stop -t 15 "$REGISTRY_NAME" >/dev/null 2>&1 || true
      if [ -d "$LEGACY_WS954_RUNTIME/registry-data" ] && [ "$data_dir" = "$NEW_REGISTRY_DATA" ]; then
        sync_tree_live "$LEGACY_WS954_RUNTIME/registry-data" "$NEW_REGISTRY_DATA" "update_changed"
      fi
      docker rm -f "$REGISTRY_NAME" >/dev/null
    fi
  fi
  WHOSCORED_REGISTRY_DATA_DIR="$data_dir" \
    docker compose -p whoscored-registry -f "$REGISTRY_COMPOSE_FILE" \
    up -d --no-deps --force-recreate --no-build "$REGISTRY_NAME"
  wait_container_healthy "$REGISTRY_NAME" 4096
}

apply_app_layer_mode() {
  local shared_busy ts bk svc ie_before ie_after
  check_repo_clean
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/stage4-wave3.lock"
  flock -n 9 || { echo "ERROR: stage4-wave3.lock is already held" >&2; exit 1; }
  exec 8>"$STATE_DIR/clubelo-auto-deliver.lock"
  flock -n 8 || { echo "ERROR: clubelo-auto-deliver.lock is held" >&2; exit 1; }
  exec 7>"$STATE_DIR/understat-auto-deliver.lock"
  flock -n 7 || { echo "ERROR: understat-auto-deliver.lock is held" >&2; exit 1; }
  exec 6>"$STATE_DIR/shared-writer-release.lock"
  flock -n 6 || { echo "ERROR: shared-writer-release.lock is held" >&2; exit 1; }

  for marker in clubelo-inflight understat-inflight shared-writer-inflight.json; do
    if [ -e "$STATE_DIR/$marker" ]; then
      echo "ERROR: refusing app-layer cutover — $STATE_DIR/$marker exists" >&2
      exit 1
    fi
  done

  shared_busy=$(query_metadb_busy postgres || true)
  if [ "$shared_busy" != "0" ]; then
    echo "ERROR: refusing app-layer cutover — shared postgres active=$shared_busy" >&2
    exit 1
  fi
  query_shared_next_run_margin || exit 1
  check_no_shared_drivers || exit 1

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave3-app-$ts"
  mkdir -p "$bk"
  echo "BACKUP_DIR=$bk"
  crontab -l > "$bk/crontab.before" 2>/dev/null || : > "$bk/crontab.before"
  [ -f "$NEW_PLATFORM_ENV" ] && cp -a "$NEW_PLATFORM_ENV" "$bk/platform.env.before"

  ie_before=$(query_import_error_files) || exit 1
  printf '%s\n' "$ie_before" > "$bk/import_errors.before"

  stage_files

  # Standalone registry (127.0.0.1:5000)
  recreate_registry_container "$NEW_REGISTRY_DATA"

  for svc in "${APP_SERVICES[@]}"; do
    case "$svc" in
      proxy_filter)
        docker stop -t 15 proxy_filter >/dev/null 2>&1 || true
        if [ -d "$LEGACY_BASE_TREE/logs/proxy_filter" ]; then
          sync_tree_live "$LEGACY_BASE_TREE/logs/proxy_filter" "$NEW_GATEWAY_LOGS/proxy_filter" "update_changed"
          chown -R 50000:0 "$NEW_GATEWAY_LOGS/proxy_filter" 2>/dev/null || true
        fi
        dp_compose up -d --no-deps --force-recreate --no-build "$svc"
        ;;
      fbref_proxy_filter)
        docker stop -t 15 fbref_proxy_filter >/dev/null 2>&1 || true
        if [ -d "$LEGACY_BASE_TREE/logs/fbref/proxy_filter" ]; then
          sync_tree_live "$LEGACY_BASE_TREE/logs/fbref/proxy_filter" "$NEW_GATEWAY_LOGS/fbref/proxy_filter" "update_changed"
          chown -R 50000:0 "$NEW_GATEWAY_LOGS/fbref/proxy_filter" 2>/dev/null || true
        fi
        dp_compose up -d --no-deps --force-recreate --no-build "$svc"
        ;;
      *)
        dp_compose up -d --no-deps --force-recreate --no-build "$svc"
        ;;
    esac
    wait_container_healthy "$svc" "$(expected_pids_for "$svc")"
  done

  ie_after=$(query_import_error_files) || exit 1
  printf '%s\n' "$ie_after" > "$bk/import_errors.after"
  check_import_error_baseline "$bk/import_errors.before" "$bk/import_errors.after"

  date -u +%FT%TZ | atomic_write "$DP_ACTIVE_MARKER" 0644
  atomic_symlink "base-tree" "$DP_CURRENT_LINK"

  sync_watchdog_and_logrotate "$bk"
  rewrite_crontab_wave3 < "$bk/crontab.before" > "$bk/crontab.after"
  crontab "$bk/crontab.after"

  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ]; then
    python3 "$PARITY_SCRIPT" --base-dir "$NEW_BASE_TREE" --override "$OVERRIDE_FILE" --layout target \
      --services "flaresolverr,proxy_filter,fbref_proxy_filter,airflow-webserver,airflow-scheduler,keycloak,jupyterhub,caddy"
  fi
  echo "APPLY_APP_LAYER_RESULT=OK"
}

apply_core_storage_mode() {
  local db busy unit svc ts bk
  check_repo_clean
  if [ ! -e "$DP_CURRENT_LINK" ] || [ ! -f "$DP_ACTIVE_MARKER" ]; then
    echo "ERROR: refusing core-storage cutover — app-layer cutover is not active yet" >&2
    exit 1
  fi
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/stage4-wave3.lock"
  flock -n 9 || { echo "ERROR: stage4-wave3.lock is already held" >&2; exit 1; }
  if [ -e "$(dirname "$PLATFORM_BACKUP_LOCK")" ]; then
    exec 8>"$PLATFORM_BACKUP_LOCK"
    flock -n 8 || { echo "ERROR: platform backup lock is held" >&2; exit 1; }
  fi

  for db in "${ALL_METADBS[@]}"; do
    busy=$(query_metadb_busy "$db" || true)
    if [ "$busy" != "0" ]; then
      echo "ERROR: refusing core-storage cutover — metadb $db active=$busy" >&2
      exit 1
    fi
  done
  for unit in "${ONESHOT_UNITS[@]}"; do
    if [ "$(systemctl is-active "$unit" 2>/dev/null || echo inactive)" = "active" ]; then
      echo "ERROR: refusing core-storage cutover — oneshot unit $unit is active" >&2
      exit 1
    fi
  done

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave3-core-$ts"
  mkdir -p "$bk"
  echo "BACKUP_DIR=$bk"

  if [ -d "$LEGACY_BASE_TREE" ]; then
    sync_tree_live "$LEGACY_BASE_TREE/configs/trino" "$NEW_BASE_TREE/configs/trino" "update_changed"
    sync_tree_live "$LEGACY_BASE_TREE/configs/seaweedfs" "$NEW_BASE_TREE/configs/seaweedfs" "update_changed"
    [ -f "$LEGACY_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" ] \
      && atomic_install "$LEGACY_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" "$NEW_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" 0755
    [ -f "$LEGACY_BASE_TREE/docker/images/postgres/init-databases.sh" ] \
      && atomic_install "$LEGACY_BASE_TREE/docker/images/postgres/init-databases.sh" "$NEW_BASE_TREE/docker/images/postgres/init-databases.sh" 0755
  fi

  for svc in "${CORE_SERVICES[@]}"; do
    dp_compose up -d --no-deps --force-recreate --no-build "$svc"
    wait_container_healthy "$svc" "$(expected_pids_for "$svc")" || exit 1
  done

  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ]; then
    python3 "$PARITY_SCRIPT" --base-dir "$NEW_BASE_TREE" --override "$OVERRIDE_FILE" --layout target
  fi
  echo "APPLY_CORE_STORAGE_RESULT=OK"
}

apply_core_auto_mode() {
  local db busy unit svc ts bk rc next_ts now_ts left
  local ss_db="sofascore-airflow-metadb" ws_db="whoscored-airflow-metadb"
  local ss_busy ws_busy ws_bf_was_paused="t"
  local ss_pools_sql="" ss_dags_sql=""
  local -a non_cont_dbs=(
    postgres
    fotmob-airflow-metadb
    transfermarkt-airflow-metadb
    espn-live-airflow-metadb-1
  )
  check_repo_clean
  if [ ! -e "$DP_CURRENT_LINK" ] || [ ! -f "$DP_ACTIVE_MARKER" ]; then
    echo "ERROR: refusing core-storage cutover — app-layer cutover is not active yet" >&2
    exit 1
  fi
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/stage4-wave3.lock"
  flock -n 9 || { echo "ERROR: stage4-wave3.lock is already held" >&2; exit 1; }
  if [ -e "$(dirname "$PLATFORM_BACKUP_LOCK")" ]; then
    exec 8>"$PLATFORM_BACKUP_LOCK"
    flock -n 8 || { echo "ERROR: platform backup lock is held" >&2; exit 1; }
  fi

  for db in "${non_cont_dbs[@]}"; do
    busy=$(query_metadb_busy "$db" || true)
    if [ "$busy" != "0" ]; then
      echo "ERROR: refusing core-storage cutover — metadb $db active=$busy" >&2
      exit 1
    fi
  done
  for unit in "${ONESHOT_UNITS[@]}"; do
    if [ "$(systemctl is-active "$unit" 2>/dev/null || echo inactive)" = "active" ]; then
      echo "ERROR: refusing core-storage cutover — oneshot unit $unit is active" >&2
      exit 1
    fi
  done
  query_shared_next_run_margin || exit 1

  # Check daily scheduled runs are idle and safely away for both continuous metadbs.
  for pair in "$ws_db:dag_ingest_whoscored" "$ss_db:dag_ingest_sofascore"; do
    local cdb cdag
    IFS=':' read -r cdb cdag <<< "$pair"
    set +e
    busy=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$cdb" psql -U airflow -d airflow -At -c "SELECT count(*) FROM dag_run WHERE dag_id = '$cdag' AND state IN ('running','queued');" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$busy" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing core-storage cutover — $cdb $cdag query failed (rc=$rc, out=${busy:-empty})" >&2
      exit 1
    fi
    if [ "$busy" != "0" ]; then
      echo "ERROR: refusing core-storage cutover — $cdb $cdag active=$busy" >&2
      exit 1
    fi
    set +e
    next_ts=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$cdb" psql -U airflow -d airflow -At -c "SELECT coalesce(min(extract(epoch from next_dagrun_create_after))::bigint, 0) FROM dag WHERE dag_id = '$cdag' AND NOT is_paused;" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$next_ts" =~ ^[0-9]+$ ]]; then
      echo "ERROR: refusing core-storage cutover — $cdb $cdag next_dagrun query failed (rc=$rc)" >&2
      exit 1
    fi
    if [ "$next_ts" != "0" ]; then
      now_ts=$(date -u +%s)
      left=$(( next_ts - now_ts ))
      if [ "$left" -lt "$SHARED_MIN_MARGIN" ]; then
        echo "ERROR: refusing core-storage cutover — next $cdag run in ${left}s (< ${SHARED_MIN_MARGIN}s)" >&2
        exit 1
      fi
    fi
  done

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave3-core-$ts"
  mkdir -p "$bk"
  echo "BACKUP_DIR=$bk"

  # Snapshot SofaScore pool slots & unpaused DAGs, plus WhoScored backfill pause state.
  set +e
  timeout -k 5 "$METADB_TIMEOUT" docker exec "$ss_db" psql -U airflow -d airflow -At -F $'\t' -c \
    "SELECT pool, slots FROM slot_pool WHERE pool IN ('sofascore_history_pool','sofascore_players_pool') ORDER BY pool;" \
    > "$bk/ss_pools.before" 2>/dev/null
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing core-storage cutover — failed snapshotting SofaScore pools" >&2
    exit 1
  fi
  set +e
  timeout -k 5 "$METADB_TIMEOUT" docker exec "$ss_db" psql -U airflow -d airflow -At -c \
    "SELECT dag_id FROM dag WHERE NOT is_paused ORDER BY dag_id;" \
    > "$bk/ss_unpaused_dags.before" 2>/dev/null
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    echo "ERROR: refusing core-storage cutover — failed snapshotting SofaScore unpaused DAGs" >&2
    exit 1
  fi
  set +e
  ws_bf_was_paused=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$ws_db" psql -U airflow -d airflow -At -c \
    "SELECT is_paused FROM dag WHERE dag_id = 'dag_backfill_whoscored';" 2>/dev/null)
  rc=$?
  set -e
  if [ "$rc" -ne 0 ] || { [ "$ws_bf_was_paused" != "t" ] && [ "$ws_bf_was_paused" != "f" ]; }; then
    echo "ERROR: refusing core-storage cutover — failed reading WhoScored backfill is_paused" >&2
    exit 1
  fi
  printf '%s\n' "$ws_bf_was_paused" > "$bk/ws_bf_was_paused.before"

  CORE_AUTO_SS_DB="$ss_db"
  CORE_AUTO_WS_DB="$ws_db"
  CORE_AUTO_BK="$bk"
  CORE_AUTO_WS_PAUSED="$ws_bf_was_paused"
  CORE_AUTO_RESTORE_ARMED=1
  restore_core_auto_sources() {
    local pool slots dag_id p_sql="" d_sql=""
    while IFS=$'\t' read -r pool slots; do
      [ -n "$pool" ] || continue
      if [[ "$pool" =~ ^[a-z0-9_]+$ ]] && [[ "$slots" =~ ^[0-9]+$ ]]; then
        p_sql+="UPDATE slot_pool SET slots=${slots} WHERE pool='${pool}';"
      fi
    done < "$CORE_AUTO_BK/ss_pools.before"
    while IFS= read -r dag_id; do
      [ -n "$dag_id" ] || continue
      if [[ "$dag_id" =~ ^[a-zA-Z0-9_]+$ ]]; then
        d_sql+="UPDATE dag SET is_paused=false WHERE dag_id='${dag_id}';"
      fi
    done < "$CORE_AUTO_BK/ss_unpaused_dags.before"
    if [ -n "$p_sql$d_sql" ]; then
      timeout -k 5 "$METADB_TIMEOUT" docker exec "$CORE_AUTO_SS_DB" psql -U airflow -d airflow -At -c "${p_sql}${d_sql}" >/dev/null 2>&1 || true
    fi
    if [ "$CORE_AUTO_WS_PAUSED" = "f" ]; then
      timeout -k 5 "$METADB_TIMEOUT" docker exec "$CORE_AUTO_WS_DB" psql -U airflow -d airflow -At -c \
        "UPDATE dag SET is_paused=false WHERE dag_id='dag_backfill_whoscored';" >/dev/null 2>&1 || true
    fi
  }
  core_auto_on_exit() {
    local exit_rc=$?
    if [ "${CORE_AUTO_RESTORE_ARMED:-0}" = "1" ]; then
      set +e
      restore_core_auto_sources
    fi
    exit "$exit_rc"
  }
  trap core_auto_on_exit EXIT

  # Pause continuous feeds & drain SofaScore pools.
  if [ -s "$bk/ss_pools.before" ]; then
    ss_pools_sql="UPDATE slot_pool SET slots=0 WHERE pool IN ('sofascore_history_pool','sofascore_players_pool');"
  fi
  if [ -s "$bk/ss_unpaused_dags.before" ]; then
    while IFS= read -r dag_id; do
      [ -n "$dag_id" ] || continue
      if [[ "$dag_id" =~ ^[a-zA-Z0-9_]+$ ]]; then
        ss_dags_sql+="UPDATE dag SET is_paused=true WHERE dag_id='${dag_id}';"
      fi
    done < "$bk/ss_unpaused_dags.before"
  fi
  if [ -n "$ss_pools_sql$ss_dags_sql" ]; then
    timeout -k 5 "$METADB_TIMEOUT" docker exec "$ss_db" psql -U airflow -d airflow -At -c "${ss_pools_sql}${ss_dags_sql}" >/dev/null
  fi
  if [ "$ws_bf_was_paused" = "f" ]; then
    timeout -k 5 "$METADB_TIMEOUT" docker exec "$ws_db" psql -U airflow -d airflow -At -c \
      "UPDATE dag SET is_paused=true WHERE dag_id='dag_backfill_whoscored';" >/dev/null
  fi

  echo "[$(date -u +%FT%TZ)] draining SofaScore/WhoScored active tasks for core-storage cutover (timeout=${CORE_DRAIN_WAIT}s)"
  local deadline=$(( $(date -u +%s) + CORE_DRAIN_WAIT ))
  while :; do
    set +e
    ss_busy=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$ss_db" psql -U airflow -d airflow -At -c \
      "SELECT count(*) FROM task_instance WHERE state IN ('running','queued','restarting');" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$ss_busy" =~ ^[0-9]+$ ]]; then
      echo "ERROR: core-storage drain query failed on $ss_db (rc=$rc, out=${ss_busy:-empty})" >&2
      exit 1
    fi
    set +e
    ws_busy=$(timeout -k 5 "$METADB_TIMEOUT" docker exec "$ws_db" psql -U airflow -d airflow -At -c \
      "SELECT count(*) FROM task_instance WHERE state IN ('running','queued','restarting');" 2>/dev/null)
    rc=$?
    set -e
    if [ "$rc" -ne 0 ] || [[ ! "$ws_busy" =~ ^[0-9]+$ ]]; then
      echo "ERROR: core-storage drain query failed on $ws_db (rc=$rc, out=${ws_busy:-empty})" >&2
      exit 1
    fi
    for db in "${non_cont_dbs[@]}"; do
      busy=$(query_metadb_busy "$db" || true)
      if [ "$busy" != "0" ]; then
        echo "ERROR: refusing core-storage cutover — metadb $db became active=$busy during drain" >&2
        exit 1
      fi
    done
    if [ "$ss_busy" = "0" ] && [ "$ws_busy" = "0" ] && check_no_shared_drivers; then
      break
    fi
    if [ "$(date -u +%s)" -ge "$deadline" ]; then
      echo "ERROR: core-storage drain timed out after ${CORE_DRAIN_WAIT}s (ss=$ss_busy ws=$ws_busy)" >&2
      exit 1
    fi
    sleep "$CORE_DRAIN_SLEEP"
  done

  query_shared_next_run_margin || exit 1

  if [ -d "$LEGACY_BASE_TREE" ]; then
    sync_tree_live "$LEGACY_BASE_TREE/configs/trino" "$NEW_BASE_TREE/configs/trino" "update_changed"
    sync_tree_live "$LEGACY_BASE_TREE/configs/seaweedfs" "$NEW_BASE_TREE/configs/seaweedfs" "update_changed"
    [ -f "$LEGACY_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" ] \
      && atomic_install "$LEGACY_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" "$NEW_BASE_TREE/scripts/seaweedfs_legacy_entrypoint.sh" 0755
    [ -f "$LEGACY_BASE_TREE/docker/images/postgres/init-databases.sh" ] \
      && atomic_install "$LEGACY_BASE_TREE/docker/images/postgres/init-databases.sh" "$NEW_BASE_TREE/docker/images/postgres/init-databases.sh" 0755
  fi

  for svc in "${CORE_SERVICES[@]}"; do
    dp_compose up -d --no-deps --force-recreate --no-build "$svc"
    wait_container_healthy "$svc" "$(expected_pids_for "$svc")" || exit 1
  done

  if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
    bash "$WATCHDOG_DIR/pin_cpus.sh"
  fi
  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ]; then
    python3 "$PARITY_SCRIPT" --base-dir "$NEW_BASE_TREE" --override "$OVERRIDE_FILE" --layout target
  fi

  restore_core_auto_sources
  CORE_AUTO_RESTORE_ARMED=0
  trap - EXIT
  echo "APPLY_CORE_STORAGE_RESULT=OK"
}

cleanup_app_legacy_mode() {
  local svc ts bk dir
  if [ ! -e "$DP_CURRENT_LINK" ] || [ ! -f "$DP_ACTIVE_MARKER" ]; then
    echo "ERROR: refusing cleanup — Wave 3 app layer is not active" >&2
    exit 1
  fi
  for svc in "$REGISTRY_NAME" "${APP_SERVICES[@]}"; do
    if [ "$(read_container_health "$svc")" != "healthy" ]; then
      echo "ERROR: refusing cleanup — $svc is not healthy" >&2
      exit 1
    fi
  done
  local -a existing_legacy_dirs=()
  for dir in \
    "$LEGACY_SS_RUNTIME" \
    "$LEGACY_WS954_RUNTIME" \
    "$LEGACY_FBREF_RUNTIME" \
    "$LEGACY_FBREF_SECRETS" \
    "$LEGACY_ENGINE29" \
    "$LEGACY_STACK_RECOVERY"; do
    if [ -d "$dir" ]; then
      existing_legacy_dirs+=("$dir")
    fi
  done
  if [ "${#existing_legacy_dirs[@]}" -gt 0 ]; then
    check_all_containers_no_legacy_refs "${existing_legacy_dirs[@]}"
  fi

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave3-app-cleanup-$ts"
  mkdir -p "$bk/stack-recovery" "$bk/fbref-949-runtime" "$bk/whoscored-954-runtime"
  [ -d "$LEGACY_STACK_RECOVERY" ] && cp -a "$LEGACY_STACK_RECOVERY"/*.yaml "$bk/stack-recovery/" 2>/dev/null || true
  [ -d "$LEGACY_FBREF_RUNTIME" ] && cp -a "$LEGACY_FBREF_RUNTIME"/*.json "$LEGACY_FBREF_RUNTIME"/*.yaml "$bk/fbref-949-runtime/" 2>/dev/null || true
  [ -d "$LEGACY_WS954_RUNTIME" ] && cp -a "$LEGACY_WS954_RUNTIME"/*.md "$LEGACY_WS954_RUNTIME"/*.json "$LEGACY_WS954_RUNTIME"/*.log "$bk/whoscored-954-runtime/" 2>/dev/null || true
  [ -d "$LEGACY_WS954_RUNTIME/deploy-949" ] && { mkdir -p "$bk/whoscored-954-runtime/deploy-949"; cp -a "$LEGACY_WS954_RUNTIME/deploy-949"/*.yaml "$bk/whoscored-954-runtime/deploy-949/" 2>/dev/null || true; }

  for dir in \
    "$LEGACY_SS_RUNTIME" \
    "$LEGACY_WS954_RUNTIME" \
    "$LEGACY_FBREF_RUNTIME" \
    "$LEGACY_FBREF_SECRETS" \
    "$LEGACY_ENGINE29" \
    "$LEGACY_STACK_RECOVERY"; do
    if [ -d "$dir" ]; then
      rm -rf "$dir"
      echo "REMOVED_LEGACY=$dir"
    fi
  done
  echo "CLEANUP_APP_LEGACY_RESULT=OK"
}

cleanup_base_tree_legacy_mode() {
  local cron_dump ts bk gitdir
  if [ ! -e "$DP_CURRENT_LINK" ] || [ ! -f "$DP_ACTIVE_MARKER" ]; then
    echo "ERROR: refusing cleanup — Wave 3 app layer is not active" >&2
    exit 1
  fi
  if [ "${VERIFY_PARITY_SKIP:-0}" != "1" ]; then
    python3 "$PARITY_SCRIPT" --base-dir "$NEW_BASE_TREE" --override "$OVERRIDE_FILE" --layout target
  fi
  cron_dump=$(crontab -l 2>/dev/null || true)
  if grep -F "$LEGACY_BASE_TREE" <<< "$cron_dump" >/dev/null 2>&1; then
    echo "ERROR: refusing cleanup — crontab still references $LEGACY_BASE_TREE" >&2
    exit 1
  fi
  if ! grep -F "TREE=$NEW_BASE_TREE /usr/local/libexec/clubelo/auto_deliver.sh" <<< "$cron_dump" >/dev/null 2>&1 \
    || ! grep -F "TREE=$NEW_BASE_TREE /usr/local/libexec/understat/auto_deliver.sh" <<< "$cron_dump" >/dev/null 2>&1; then
    echo "ERROR: refusing cleanup — crontab missing TREE=$NEW_BASE_TREE on clubelo/understat auto_deliver" >&2
    exit 1
  fi
  check_all_containers_no_legacy_refs "$LEGACY_BASE_TREE"

  ts=$(date -u +%Y%m%dT%H%M%SZ)
  bk="$BACKUP_ROOT/stage4-wave3-basetree-cleanup-$ts"
  mkdir -p "$bk"
  if [ -d "$LEGACY_BASE_TREE" ]; then
    git -C "$LEGACY_BASE_TREE" --no-optional-locks status --porcelain > "$bk/git-status.txt" 2>/dev/null || true
    git -C "$LEGACY_BASE_TREE" --no-optional-locks diff HEAD > "$bk/git-diff.patch" 2>/dev/null || true
    if [ -f "$LEGACY_BASE_TREE/.git" ]; then
      gitdir=$(sed -n 's/^gitdir:[[:space:]]*//p' "$LEGACY_BASE_TREE/.git" | head -n 1)
      if [ -n "$gitdir" ] && [ -d "$gitdir" ]; then
        mv "$gitdir" "$bk/worktree.gitmeta"
      fi
    fi
    rm -rf "$LEGACY_BASE_TREE"
    echo "REMOVED_LEGACY=$LEGACY_BASE_TREE"
  fi
  echo "CLEANUP_BASE_TREE_LEGACY_RESULT=OK"
}

run_bg_mode() {
  local unit="$1" log_file="$2" target_flag="$3"
  mkdir -p "$(dirname "$log_file")"
  if [ "$(systemctl is-active "${unit}.service" 2>/dev/null || true)" = "failed" ]; then
    systemctl reset-failed "${unit}.service" 2>/dev/null || true
  fi
  systemd-run --unit="$unit" --property=StandardOutput="append:$log_file" --property=StandardError="append:$log_file" \
    /bin/bash "$0" "$target_flag"
  echo "BG_UNIT=$unit"
  echo "BG_LOG=$log_file"
}

rollback_mode() {
  local bk="$1" f svc env_item
  local -a env_flags=()
  if [ -z "$bk" ] || [ ! -d "$bk" ]; then
    echo "ERROR: usage: $0 --rollback <BACKUP_DIR>" >&2
    exit 2
  fi
  mkdir -p "$STATE_DIR"
  exec 9>"$STATE_DIR/stage4-wave3.lock"
  flock -n 9 || { echo "ERROR: stage4-wave3.lock is already held" >&2; exit 1; }

  for svc in "${CORE_SERVICES[@]}"; do
    if [ "$(read_container_wd "$svc")" = "$NEW_BASE_TREE" ]; then
      echo "ERROR: refusing rollback — core service $svc already runs from $NEW_BASE_TREE" >&2
      exit 1
    fi
  done

  if [ -d "$LEGACY_BASE_TREE" ]; then
    IFS=':' read -r -a _rb_env_layers <<< "$LEGACY_BASE_ENV_FILES"
    if [ "${#_rb_env_layers[@]}" -eq 0 ]; then
      echo "ERROR: refusing rollback — LEGACY_BASE_ENV_FILES is empty" >&2
      exit 1
    fi
    for env_item in "${_rb_env_layers[@]}"; do
      if [ ! -f "$env_item" ]; then
        echo "ERROR: refusing rollback — legacy env layer missing: $env_item" >&2
        exit 1
      fi
      env_flags+=(--env-file "$env_item")
    done
  fi

  if [ -f "$bk/crontab.before" ]; then
    crontab "$bk/crontab.before"
  fi
  for f in status_page.py platform_backup.sh worktree_janitor.py; do
    [ -f "$bk/$f.before" ] && atomic_install "$bk/$f.before" "$WATCHDOG_DIR/$f" 0755
  done
  [ -f "$bk/dpf-watchdog-varlib.before" ] && atomic_install "$bk/dpf-watchdog-varlib.before" "$LOGROTATE_FILE" 0644
  [ -f "$bk/platform.env.before" ] && atomic_install "$bk/platform.env.before" "$NEW_PLATFORM_ENV" 0600

  if [ -d "$LEGACY_BASE_TREE" ]; then
    rm -f "$DP_CURRENT_LINK" "$DP_ACTIVE_MARKER"
    if [ -d "$LEGACY_WS954_RUNTIME/registry-data" ]; then
      recreate_registry_container "$LEGACY_WS954_RUNTIME/registry-data"
    fi
    for svc in "${APP_SERVICES[@]}"; do
      case "$svc" in
        proxy_filter)
          docker stop -t 15 proxy_filter >/dev/null 2>&1 || true
          if [ -d "$NEW_GATEWAY_LOGS/proxy_filter" ]; then
            sync_tree_live "$NEW_GATEWAY_LOGS/proxy_filter" "$LEGACY_BASE_TREE/logs/proxy_filter" "update_changed"
            chown -R 50000:0 "$LEGACY_BASE_TREE/logs/proxy_filter" 2>/dev/null || true
          fi
          ;;
        fbref_proxy_filter)
          docker stop -t 15 fbref_proxy_filter >/dev/null 2>&1 || true
          if [ -d "$NEW_GATEWAY_LOGS/fbref/proxy_filter" ]; then
            sync_tree_live "$NEW_GATEWAY_LOGS/fbref/proxy_filter" "$LEGACY_BASE_TREE/logs/fbref/proxy_filter" "update_changed"
            chown -R 50000:0 "$LEGACY_BASE_TREE/logs/fbref/proxy_filter" 2>/dev/null || true
          fi
          ;;
      esac
      docker compose -p data-platform \
        --project-directory "$LEGACY_BASE_TREE" \
        "${env_flags[@]}" \
        -f "$LEGACY_BASE_TREE/compose.yaml" \
        -f "$OVERRIDE_FILE" \
        up -d --no-deps --force-recreate --no-build "$svc"
      wait_container_healthy "$svc" "$(expected_pids_for "$svc")"
    done
    if [ -x "$WATCHDOG_DIR/pin_cpus.sh" ]; then
      bash "$WATCHDOG_DIR/pin_cpus.sh"
    fi
  fi
  echo "ROLLBACK_RESULT=OK"
}

case "$MODE" in
  --check) check_mode ;;
  --stage) stage_mode ;;
  --apply-app-layer) apply_app_layer_mode ;;
  --apply-app-layer-bg) run_bg_mode "$WAVE3_APP_BG_UNIT" "$WAVE3_APP_BG_LOG" --apply-app-layer ;;
  --cleanup-app-legacy) cleanup_app_legacy_mode ;;
  --apply-core-storage) apply_core_storage_mode ;;
  --apply-core-storage-bg) run_bg_mode "$WAVE3_CORE_BG_UNIT" "$WAVE3_CORE_BG_LOG" --apply-core-storage ;;
  --apply-core-auto) apply_core_auto_mode ;;
  --apply-core-auto-bg) run_bg_mode "$WAVE3_CORE_BG_UNIT" "$WAVE3_CORE_BG_LOG" --apply-core-auto ;;
  --cleanup-base-tree-legacy|--cleanup-base-tree) cleanup_base_tree_legacy_mode ;;
  --rollback) rollback_mode "$ROLLBACK_DIR" ;;
  *)
    echo "ERROR: unknown mode: $MODE" >&2
    exit 2
    ;;
esac
