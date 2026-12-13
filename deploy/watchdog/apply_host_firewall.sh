#!/usr/bin/env bash
# Idempotent host firewall guard for Data Platform Football (INPUT + DOCKER-USER).
#
# Why this exists:
#   1. Host firewall rules added live (blocking container->host sshd:22, locking
#      fotmob-meter-receiver :18084 to lo + live trino IP, isolating flaresolverr
#      on dp-backend, ensuring DOCKER-USER exists for IPv4/IPv6 Fail2ban) vanish
#      on host reboot or docker.service restart without a persistent unit.
#   2. Container IPs on dp-backend are dynamic: hardcoding trino's old IP breaks
#      Trino event-listener delivery to :18084 on the next `recreate --no-deps trino`.
#
# Safety invariants:
#   - Requires an explicit mode: --dry-run | --check | --apply | --print-systemd-unit
#   - Never flushes INPUT or DOCKER-USER; never touches Fail2ban f2b-* rules.
#   - Every managed rule carries `-m comment --comment dpf-fw-managed` so stale
#     IP rules are pruned cleanly after container recreates.

set -euo pipefail

DOCKER_BIN="${DPF_FW_DOCKER_BIN:-docker}"
IPTABLES_BIN="${DPF_FW_IPTABLES_BIN:-iptables}"
IP6TABLES_BIN="${DPF_FW_IP6TABLES_BIN:-ip6tables}"
BACKEND_NET="${DPF_FW_BACKEND_NETWORK:-dp-backend}"
METER_PORT="${DPF_FW_METER_PORT:-18084}"
LOCK_FILE="${DPF_FW_LOCK_FILE:-/run/dpf-host-firewall.lock}"
MANAGED_TAG="dpf-fw-managed"

MODE=""
while (($#)); do
  case "$1" in
    --dry-run) MODE="dry-run" ;;
    --check) MODE="check" ;;
    --apply) MODE="apply" ;;
    --print-systemd-unit) MODE="systemd" ;;
    --print-systemd-timer) MODE="systemd-timer" ;;
    -h|--help)
      echo "Usage: $0 (--dry-run | --check | --apply | --print-systemd-unit | --print-systemd-timer)"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$1'" >&2
      exit 2
      ;;
  esac
  shift
done

if [[ -z "${MODE}" ]]; then
  echo "ERROR: explicit mode required (--dry-run | --check | --apply | --print-systemd-unit | --print-systemd-timer)" >&2
  exit 2
fi

if [[ "${MODE}" == "systemd" ]]; then
  cat <<'EOF'
[Unit]
Description=Data Platform Football Host & Docker-User Firewall Guard
After=network-online.target docker.service
Requires=docker.service
PartOf=docker.service

[Service]
Type=oneshot
ExecStart=/root/watchdog/apply_host_firewall.sh --apply

[Install]
WantedBy=multi-user.target
EOF
  exit 0
fi

if [[ "${MODE}" == "systemd-timer" ]]; then
  cat <<'EOF'
[Unit]
Description=Periodic reconciliation of Data Platform Football container-IP firewall rules

[Timer]
OnBootSec=45s
OnUnitActiveSec=60s
AccuracySec=10s
Unit=dpf-host-firewall.service

[Install]
WantedBy=timers.target
EOF
  exit 0
fi

validate_ipv4() {
  local ip="$1"
  [[ "${ip}" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]
}

container_backend_ip() {
  local name="$1" raw=""
  raw="$("${DOCKER_BIN}" inspect --format "{{with index .NetworkSettings.Networks \"${BACKEND_NET}\"}}{{.IPAddress}}{{end}}" "${name}" 2>/dev/null || true)"
  raw="${raw%%/*}"
  if [[ -n "${raw}" ]] && validate_ipv4 "${raw}"; then
    printf '%s' "${raw}"
  fi
}

resolve_topology() {
  local net_id="" gw=""
  net_id="$("${DOCKER_BIN}" network inspect --format '{{.Id}}' "${BACKEND_NET}" 2>/dev/null || true)"
  BACKEND_BRIDGE=""
  if [[ "${net_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    BACKEND_BRIDGE="br-${net_id:0:12}"
  fi

  gw="$("${DOCKER_BIN}" network inspect --format '{{range .IPAM.Config}}{{.Gateway}} {{end}}' "${BACKEND_NET}" 2>/dev/null | awk '{print $1}' || true)"
  gw="${gw%%/*}"
  if [[ -n "${gw}" ]] && validate_ipv4 "${gw}"; then
    BACKEND_GW="${gw}"
  else
    BACKEND_GW=""
  fi
}

build_desired_rules() {
  DESIRED_V4=()
  DESIRED_V6=()

  # 1. Block container bridges from initiating SSH connections to host sshd (:22).
  DESIRED_V4+=("INPUT -i docker0 -p tcp -m tcp --dport 22 -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
  DESIRED_V4+=("INPUT -i br-+ -p tcp -m tcp --dport 22 -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
  DESIRED_V6+=("INPUT -i docker0 -p tcp -m tcp --dport 22 -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
  DESIRED_V6+=("INPUT -i br-+ -p tcp -m tcp --dport 22 -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")

  # 2. Restrict host fotmob-meter-receiver (:18084 on dp-backend gateway) to lo + live trino IP.
  # Rules are inserted at top of INPUT in reverse order or appended before final DROP;
  # we maintain exact order by inserting at deterministic positions or appending in order.
  if [[ -n "${BACKEND_GW}" ]]; then
    DESIRED_V4+=("INPUT -d ${BACKEND_GW}/32 -i lo -p tcp -m tcp --dport ${METER_PORT} -m comment --comment ${MANAGED_TAG} -j ACCEPT")
    local trino_ip=""
    trino_ip="$(container_backend_ip trino)"
    if [[ -n "${trino_ip}" && -n "${BACKEND_BRIDGE}" ]]; then
      DESIRED_V4+=("INPUT -s ${trino_ip}/32 -d ${BACKEND_GW}/32 -i ${BACKEND_BRIDGE} -p tcp -m tcp --dport ${METER_PORT} -m comment --comment ${MANAGED_TAG} -j ACCEPT")
    fi
    DESIRED_V4+=("INPUT -d ${BACKEND_GW}/32 -p tcp -m tcp --dport ${METER_PORT} -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
  fi

  # 3. Isolate untrusted browser container flaresolverr on dp-backend from data/auth planes.
  local fs_ip=""
  fs_ip="$(container_backend_ip flaresolverr)"
  if [[ -n "${fs_ip}" && -n "${BACKEND_BRIDGE}" ]]; then
    local spec target_name target_ports target_ip
    local -a targets=(
      "lakekeeper:8181,9000"
      "postgres:5432"
      "redis:6379"
      "trino:8443"
      "keycloak:8080,9000"
      "opensearch:9200"
      "openmetadata-server:8585,8586"
      "airflow-webserver:8080"
      "espn-live-airflow-webserver-1:8080"
    )
    for spec in "${targets[@]}"; do
      target_name="${spec%%:*}"
      target_ports="${spec#*:}"
      target_ip="$(container_backend_ip "${target_name}")"
      [[ -n "${target_ip}" ]] || continue
      if [[ "${target_ports}" == *,* ]]; then
        DESIRED_V4+=("DOCKER-USER -s ${fs_ip}/32 -d ${target_ip}/32 -i ${BACKEND_BRIDGE} -o ${BACKEND_BRIDGE} -p tcp -m multiport --dports ${target_ports} -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
      else
        DESIRED_V4+=("DOCKER-USER -s ${fs_ip}/32 -d ${target_ip}/32 -i ${BACKEND_BRIDGE} -o ${BACKEND_BRIDGE} -p tcp -m tcp --dport ${target_ports} -m conntrack --ctstate NEW -m comment --comment ${MANAGED_TAG} -j DROP")
      fi
    done
  fi
}

ensure_chain() {
  local bin="$1" chain="$2"
  if ! "${bin}" -S "${chain}" >/dev/null 2>&1; then
    if [[ "${MODE}" == "dry-run" ]]; then
      echo "[dry-run] ${bin} -N ${chain}"
    elif [[ "${MODE}" == "apply" ]]; then
      "${bin}" -N "${chain}"
    else
      echo "MISSING_CHAIN: ${bin} ${chain}"
      DRIFT_COUNT=$((DRIFT_COUNT + 1))
    fi
  fi
}

reconcile_chain_ordered() {
  local bin="$1" chain="$2"
  shift 2
  local -a chain_desired=("$@")

  local existing="" line rule_spec found want
  existing="$("${bin}" -S "${chain}" 2>/dev/null || true)"

  local -a current_managed=()
  local seen_return=0 managed_after_return=0
  while IFS= read -r line; do
    if [[ "${chain}" == "DOCKER-USER" && "${line}" == "-A DOCKER-USER -j RETURN" ]]; then
      seen_return=1
      continue
    fi
    if [[ "${line}" == "-A ${chain} "* && ( "${line}" == *"--comment ${MANAGED_TAG}"* || "${line}" == *"--comment \"${MANAGED_TAG}\""* ) ]]; then
      rule_spec="${line#-A }"
      rule_spec="${rule_spec//\"${MANAGED_TAG}\"/${MANAGED_TAG}}"
      current_managed+=("${rule_spec}")
      if (( seen_return )); then
        managed_after_return=1
      fi
    fi
  done <<<"${existing}"

  local exact_match=1
  if (( managed_after_return )) || (( ${#current_managed[@]} != ${#chain_desired[@]} )); then
    exact_match=0
  else
    local idx
    for ((idx = 0; idx < ${#chain_desired[@]}; idx++)); do
      if [[ "${current_managed[$idx]}" != "${chain_desired[$idx]}" ]]; then
        exact_match=0
        break
      fi
    done
  fi

  if (( exact_match )); then
    return 0
  fi

  if [[ "${MODE}" == "check" ]]; then
    for rule_spec in "${current_managed[@]}"; do
      found=0
      for want in "${chain_desired[@]}"; do
        if [[ "${rule_spec}" == "${want}" ]]; then
          found=1
          break
        fi
      done
      if (( ! found )); then
        echo "STALE_RULE: ${bin} -A ${rule_spec}"
        DRIFT_COUNT=$((DRIFT_COUNT + 1))
      fi
    done
    for want in "${chain_desired[@]}"; do
      found=0
      for rule_spec in "${current_managed[@]}"; do
        if [[ "${rule_spec}" == "${want}" ]]; then
          found=1
          break
        fi
      done
      if (( ! found )); then
        echo "MISSING_RULE: ${bin} -A ${want}"
        DRIFT_COUNT=$((DRIFT_COUNT + 1))
      fi
    done
    if (( managed_after_return )); then
      echo "ORDER_DRIFT: ${bin} ${chain} has managed rule after -j RETURN"
      DRIFT_COUNT=$((DRIFT_COUNT + 1))
    elif (( ${#current_managed[@]} == ${#chain_desired[@]} )); then
      # Same set of rules, wrong order (e.g. DROP before ACCEPT).
      echo "ORDER_DRIFT: ${bin} ${chain} managed rule order does not match desired sequence"
      DRIFT_COUNT=$((DRIFT_COUNT + 1))
    fi
  elif [[ "${MODE}" == "dry-run" ]]; then
    for rule_spec in "${current_managed[@]}"; do
      echo "[dry-run] ${bin} -D ${rule_spec}"
    done
    local pos=1
    for want in "${chain_desired[@]}"; do
      echo "[dry-run] ${bin} -I ${chain} ${pos} ${want#${chain} }"
      pos=$((pos + 1))
    done
  elif [[ "${MODE}" == "apply" ]]; then
    for rule_spec in "${current_managed[@]}"; do
      # shellcheck disable=SC2086
      "${bin}" -D ${rule_spec}
    done
    local pos=1
    for want in "${chain_desired[@]}"; do
      local tail_spec="${want#${chain} }"
      # shellcheck disable=SC2086
      "${bin}" -I "${chain}" "${pos}" ${tail_spec}
      pos=$((pos + 1))
    done
  fi
}

reconcile_family() {
  local bin="$1"
  shift
  local -a desired=("$@")

  ensure_chain "${bin}" "DOCKER-USER"

  local -a input_desired=() du_desired=()
  local want
  for want in "${desired[@]}"; do
    if [[ "${want}" == INPUT\ * ]]; then
      input_desired+=("${want}")
    elif [[ "${want}" == DOCKER-USER\ * ]]; then
      du_desired+=("${want}")
    fi
  done

  reconcile_chain_ordered "${bin}" "INPUT" "${input_desired[@]}"
  reconcile_chain_ordered "${bin}" "DOCKER-USER" "${du_desired[@]}"
}

if [[ "${MODE}" == "apply" ]]; then
  exec 9>"${LOCK_FILE}"
  if ! flock -n 9; then
    echo "ERROR: another apply_host_firewall.sh instance holds ${LOCK_FILE}" >&2
    exit 1
  fi
fi

DRIFT_COUNT=0
resolve_topology
build_desired_rules
reconcile_family "${IPTABLES_BIN}" "${DESIRED_V4[@]}"
if command -v "${IP6TABLES_BIN}" >/dev/null 2>&1; then
  reconcile_family "${IP6TABLES_BIN}" "${DESIRED_V6[@]}"
fi

if [[ "${MODE}" == "check" ]]; then
  if (( DRIFT_COUNT > 0 )); then
    echo "FAIL: ${DRIFT_COUNT} firewall rule drift(s) detected" >&2
    exit 1
  fi
  echo "OK: host firewall rules match desired topology"
fi
