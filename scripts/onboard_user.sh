#!/bin/bash
# Онбординг юзера платформы одной командой (issue #861):
#   scripts/onboard_user.sh <username> <email> [группа]
# Группа: viewers (default — только Superset-дашборды) | analysts | platform-admins.
# Создаёт юзера в Keycloak (realm football), выдаёт временный пароль (смена при
# первом входе), кладёт в группу и для analysts / platform-admins идемпотентно
# синхронизирует configs/trino/groups.txt (hot-reload 30с без рестарта Trino).
# Существующий username = громкая ошибка kcadm (скрипт не идемпотентен намеренно).
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE=(./scripts/compose.sh --env-file .env)
TRINO_GROUPS_FILE="${TRINO_GROUPS_FILE:-configs/trino/groups.txt}"

USAGE="usage: onboard_user.sh <username> <email> [viewers|analysts|platform-admins]"
USERNAME=${1:?${USAGE}}
EMAIL=${2:?${USAGE}}
GROUP=${3:-viewers}
case "${GROUP}" in
    viewers|analysts|platform-admins) ;;
    *) echo "ERROR: неизвестная группа '${GROUP}'. ${USAGE}" >&2; exit 1 ;;
esac

if [[ ! "${USERNAME}" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ERROR: недопустимое имя пользователя '${USERNAME}'" >&2
    exit 1
fi

sync_trino_group_member() {
    local group_name="$1" user_name="$2" groups_file="$3"
    python3 - "${group_name}" "${user_name}" "${groups_file}" <<'PY'
import pathlib
import sys

group_name, user_name, path_str = sys.argv[1], sys.argv[2], sys.argv[3]
path = pathlib.Path(path_str)
lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
updated = False
out: list[str] = []
prefix = f"{group_name}:"
for line in lines:
    stripped = line.strip()
    if not stripped.startswith("#") and stripped.startswith(prefix):
        members = [m.strip() for m in stripped[len(prefix):].split(",") if m.strip()]
        if user_name not in members:
            members.append(user_name)
        out.append(f"{group_name}:{','.join(members)}")
        updated = True
    else:
        out.append(line)
if not updated:
    out.append(f"{group_name}:{user_name}")
path.write_text("\n".join(out) + "\n", encoding="utf-8")
PY
}

if [[ "${ONBOARD_SYNC_GROUPS_ONLY:-0}" == "1" ]]; then
    if [[ "${GROUP}" == "analysts" || "${GROUP}" == "platform-admins" ]]; then
        sync_trino_group_member "${GROUP}" "${USERNAME}" "${TRINO_GROUPS_FILE}"
    fi
    exit 0
fi

KC_ADMIN=$(grep '^KC_BOOTSTRAP_ADMIN_USERNAME=' .env | cut -d= -f2-)
KC_ADMIN=${KC_ADMIN:-admin}
KC_PASS=$(grep '^KC_BOOTSTRAP_ADMIN_PASSWORD=' .env | cut -d= -f2-)
if [ -z "${KC_PASS}" ] || [[ "${KC_PASS}" == \<* ]]; then
    echo "ERROR: KC_BOOTSTRAP_ADMIN_PASSWORD не задан в .env" >&2
    exit 1
fi
TEMP_PASSWORD=$(openssl rand -base64 12)

kcadm() {
    "${COMPOSE[@]}" exec -T keycloak /opt/keycloak/bin/kcadm.sh "$@"
}

kcadm config credentials --server http://localhost:8080 --realm master \
    --user "${KC_ADMIN}" --password "${KC_PASS}" >/dev/null

kcadm create users -r football \
    -s "username=${USERNAME}" -s "email=${EMAIL}" -s enabled=true

kcadm set-password -r football --username "${USERNAME}" \
    --new-password "${TEMP_PASSWORD}" --temporary

USER_ID=$(kcadm get users -r football -q "username=${USERNAME}" -q exact=true --fields id \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')
GROUP_ID=$(kcadm get groups -r football --fields id,name \
    | GROUP="${GROUP}" python3 -c 'import json,os,sys; print(next(g["id"] for g in json.load(sys.stdin) if g["name"] == os.environ["GROUP"]))')
kcadm update "users/${USER_ID}/groups/${GROUP_ID}" -r football -n

if [[ "${GROUP}" == "analysts" || "${GROUP}" == "platform-admins" ]]; then
    sync_trino_group_member "${GROUP}" "${USERNAME}" "${TRINO_GROUPS_FILE}"
fi

echo "OK: юзер ${USERNAME} заведён в группе ${GROUP}"
echo "Временный пароль (Keycloak попросит сменить при первом входе): ${TEMP_PASSWORD}"
