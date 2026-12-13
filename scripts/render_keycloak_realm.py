#!/usr/bin/env python3
"""Рендер realm-импорта Keycloak из шаблона (паттерн как у seaweedfs s3.config.json).

Читает configs/keycloak/realm-football.json.example, подставляет __VAR__ из .env,
атомарно пишет configs/keycloak/realm-football.json (в .gitignore, chmod 0640 +
0:0 при запуске от root, так как в quay.io/keycloak/keycloak:26.3 пользователь
keycloak имеет uid=1000 и gid=0).
Падает, если какой-то __VAR__ не найден в .env, остался в результате или путь занят каталогом.
"""

import json
import os
import re
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
TEMPLATE = REPO / "configs/keycloak/realm-football.json.example"
TARGET = REPO / "configs/keycloak/realm-football.json"
ENV_FILE = REPO / ".env"
KEYCLOAK_CONTAINER_GID = 0


def load_env(path: Path) -> dict[str, str]:
    env = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        env[key.strip()] = value.strip()
    return env


def render_realm(
    template_path: Path = TEMPLATE,
    env_path: Path = ENV_FILE,
    target_path: Path = TARGET,
) -> int:
    if not env_path.exists():
        print(f"ERROR: {env_path} не найден", file=sys.stderr)
        return 1
    if target_path.is_dir():
        print(
            f"ERROR: {target_path} является каталогом (автосоздан Docker bind-mount); "
            f"удалите пустой каталог перед рендером",
            file=sys.stderr,
        )
        return 1

    env = load_env(env_path)
    text = template_path.read_text(encoding="utf-8")

    def substitute(match: re.Match) -> str:
        var = match.group(1)
        if var not in env or not env[var] or env[var].startswith("<"):
            raise KeyError(var)
        return env[var]

    try:
        rendered = re.sub(r"__([A-Z0-9_]+)__", substitute, text)
    except KeyError as e:
        print(f"ERROR: в .env нет значения для {e}", file=sys.stderr)
        return 1

    json.loads(rendered)  # валидность JSON после подстановки
    target_path.parent.mkdir(parents=True, exist_ok=True)
    # Атомарная запись через 0600 временный файл (без окна 0644 до chmod):
    # файл содержит 5 секретов OIDC-клиентов; в quay.io/keycloak/keycloak:26.3
    # runtime-пользователь uid=1000, gid=0(root), поэтому 0:0 0640 даёт чтение
    # контейнеру keycloak без раскрытия секретов локальной группе 1000 на хосте.
    fd, tmp_str = tempfile.mkstemp(
        prefix=".realm-football.", suffix=".tmp", dir=str(target_path.parent)
    )
    tmp_path = Path(tmp_str)
    try:
        os.write(fd, rendered.encode("utf-8"))
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            os.fchown(fd, 0, KEYCLOAK_CONTAINER_GID)
        os.fchmod(fd, 0o640)
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(tmp_path, target_path)
    except Exception:
        if fd >= 0:
            os.close(fd)
        tmp_path.unlink(missing_ok=True)
        raise
    try:
        rel = target_path.relative_to(REPO)
    except ValueError:
        rel = target_path
    print(f"OK: {rel}")
    return 0


def main() -> int:
    return render_realm()


if __name__ == "__main__":
    sys.exit(main())
