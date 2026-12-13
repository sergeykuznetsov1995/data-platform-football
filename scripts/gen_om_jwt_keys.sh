#!/usr/bin/env bash
# Генерация RSA-keypair для подписи бот-JWT OpenMetadata (#866).
# Дефолтные ключи образа openmetadata/server публично известны
# (kid Gb389a-9f76-gdjs-a92j-0242bk94356, приватник лежит в каждом образе) —
# с ними любой может подделать токен ingestion-bot и получить админ-доступ
# к API. Перед публикацией meta наружу свои ключи ОБЯЗАТЕЛЬНЫ.
# Формат — DER (PKCS#8 приватный + X.509 публичный), как ждёт
# jwtTokenConfiguration OM. После генерации прописать в .env:
#   OM_RSA_PUBLIC_KEY_FILE_PATH / OM_RSA_PRIVATE_KEY_FILE_PATH /
#   OM_JWT_ISSUER / OM_JWT_KEY_ID (см. .env.example) — и перевыпустить
#   OM_JWT_TOKEN (старые бот-токены после смены ключей невалидны).
set -euo pipefail
umask 027

DIR="${OM_JWTKEYS_DIR:-$(cd "$(dirname "$0")/.." && pwd)/configs/openmetadata/jwtkeys}"
OM_CONTAINER_GID="${OM_CONTAINER_GID:-1000}"

if [[ -f "${DIR}/private_key.der" ]]; then
    echo "ERROR: ${DIR}/private_key.der уже существует." >&2
    echo "Ротация инвалидирует ВСЕ бот-токены (OM_JWT_TOKEN придётся перевыпускать)." >&2
    echo "Если это осознанно — удалите каталог вручную и запустите снова." >&2
    exit 1
fi

mkdir -p "${DIR}"
TMP_PEM="${DIR}/.private_key.pem"
trap 'rm -f "${TMP_PEM}"' EXIT

openssl genrsa -out "${TMP_PEM}" 2048 2>/dev/null
openssl pkcs8 -topk8 -inform PEM -outform DER -in "${TMP_PEM}" \
    -out "${DIR}/private_key.der" -nocrypt
openssl rsa -in "${TMP_PEM}" -pubout -outform DER \
    -out "${DIR}/public_key.der" 2>/dev/null

# 0750 / 0640 (без other::r-- на приватном RSA-ключе): при запуске от root
# выдаём группу UID/GID контейнера openmetadata (1000), публичный ключ — 0644.
if [[ "$(id -u)" == "0" ]]; then
    chown "0:${OM_CONTAINER_GID}" "${DIR}" "${DIR}/private_key.der" "${DIR}/public_key.der"
fi
chmod 750 "${DIR}"
chmod 640 "${DIR}/private_key.der"
chmod 644 "${DIR}/public_key.der"

echo "OK: ключи в ${DIR}"
echo "Предлагаемый OM_JWT_KEY_ID=$(cat /proc/sys/kernel/random/uuid)"
echo "Дальше: раскомментировать OM_RSA_*/OM_JWT_ISSUER/OM_JWT_KEY_ID в .env"
echo "и перевыпустить токен ingestion-bot (Settings → Bots) в OM_JWT_TOKEN."
