# Вход в Airflow (docs/design/analyst-access.md, фаза 6).
#
# AIRFLOW_OAUTH_ENABLED=true  -> SSO через Keycloak (ТОЛЬКО группы analysts = Viewer
#                                и platform-admins = Admin; группа viewers и юзеры
#                                без разрешённых групп отсекаются на входе)
# иначе                       -> обычная форма логина (AUTH_DB, локальный админ)
#
# Break-glass: если Keycloak лежит, поставь AIRFLOW_OAUTH_ENABLED=false в .env
# и пересоздай ТОЛЬКО webserver:
# ./scripts/compose.sh --env-file .env up -d --no-deps --force-recreate airflow-webserver
#
# Читает только webserver; scheduler этот файл игнорирует.
from __future__ import annotations

import logging
import os
from typing import Any

from flask_appbuilder.security.manager import AUTH_DB, AUTH_OAUTH

log = logging.getLogger(__name__)

WTF_CSRF_ENABLED = True
SESSION_COOKIE_SECURE = True
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"

ALLOWED_OAUTH_GROUPS: frozenset[str] = frozenset({"analysts", "platform-admins"})
OAUTH_ROLE_MAP: dict[str, list[str]] = {
    "analysts": ["Viewer"],
    "platform-admins": ["Admin"],
}


def resolve_allowed_airflow_role_names(role_keys: Any) -> list[str]:
    """Вернуть список FAB-ролей строго по разрешённым группам Keycloak.

    Пользователи из группы ``viewers`` (саморегистрация на лендинге) или без групп
    получают пустой список ``[]`` и не допускаются в Airflow.
    """
    if not role_keys:
        return []
    resolved: list[str] = []
    for group_name in role_keys:
        for role_name in OAUTH_ROLE_MAP.get(str(group_name), ()):
            if role_name not in resolved:
                resolved.append(role_name)
    return resolved


try:
    from airflow.providers.fab.auth_manager.security_manager.override import (
        FabAirflowSecurityManagerOverride as _BaseAirflowSecurityManager,
    )
except ImportError:  # pragma: no cover - Airflow 2.7 fallback or offline host tests
    try:
        from airflow.www.security import (  # type: ignore[no-redef]
            AirflowSecurityManager as _BaseAirflowSecurityManager,
        )
    except ImportError:
        _BaseAirflowSecurityManager = object  # type: ignore[misc,assignment]


class AirflowKeycloakSecurityManager(_BaseAirflowSecurityManager):  # type: ignore[misc]
    """Отсекает самозарегистрированных ``viewers`` до создания сессии и записи в ab_user."""

    def _oauth_calculate_user_roles(self, userinfo: dict[str, Any]) -> list[Any]:
        role_names = resolve_allowed_airflow_role_names(userinfo.get("role_keys"))
        roles = []
        for role_name in role_names:
            role_obj = self.find_role(role_name)
            if role_obj is not None and role_obj not in roles:
                roles.append(role_obj)
        return roles

    def auth_user_oauth(self, userinfo: dict[str, Any]) -> Any:
        user_groups = {str(g) for g in (userinfo.get("role_keys") or ())}
        if not (user_groups & ALLOWED_OAUTH_GROUPS):
            log.warning(
                "Airflow OAuth login denied for username=%r: groups=%r not in %r",
                userinfo.get("username"),
                sorted(user_groups),
                sorted(ALLOWED_OAUTH_GROUPS),
            )
            return None
        return super().auth_user_oauth(userinfo)


if os.environ.get("AIRFLOW_OAUTH_ENABLED", "").lower() == "true":
    ISSUER = os.environ["OIDC_ISSUER"]

    AUTH_TYPE = AUTH_OAUTH
    SECURITY_MANAGER_CLASS = AirflowKeycloakSecurityManager
    OAUTH_PROVIDERS = [
        {
            "name": "keycloak",
            "icon": "fa-key",
            "token_key": "access_token",
            "remote_app": {
                "client_id": "airflow",
                "client_secret": os.environ["AIRFLOW_OIDC_CLIENT_SECRET"],
                # discovery: token/authorize/jwks_uri из metadata (без jwks_uri
                # authlib падает на валидации id_token: Missing "jwks_uri")
                "server_metadata_url": f"{ISSUER}/.well-known/openid-configuration",
                # FAB-провайдер keycloak дёргает {api_base_url}openid-connect/userinfo
                "api_base_url": f"{ISSUER}/protocol/",
                "client_kwargs": {"scope": "openid email profile groups"},
            },
        }
    ]

    # Авторегистрация разрешена ТОЛЬКО для прошедших фильтр ALLOWED_OAUTH_GROUPS
    # в AirflowKeycloakSecurityManager; роли синхронизируются строго по OAUTH_ROLE_MAP.
    AUTH_USER_REGISTRATION = True
    AUTH_USER_REGISTRATION_ROLE = "Public"
    AUTH_ROLES_SYNC_AT_LOGIN = True
    AUTH_ROLES_MAPPING = dict(OAUTH_ROLE_MAP)
else:
    AUTH_TYPE = AUTH_DB
