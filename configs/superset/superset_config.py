# =============================================================================
# Superset Configuration
# =============================================================================
# Mounted at /app/pythonpath/superset_config.py inside the container.
# Loaded automatically by Superset because /app/pythonpath is on PYTHONPATH.
# Reference: https://github.com/apache/superset/blob/master/docker/pythonpath_dev/superset_config.py
# =============================================================================

import os
from typing import Any
from cachelib.redis import RedisCache
from celery.schedules import crontab  # noqa: F401  (kept for users who add scheduled jobs)


# -----------------------------------------------------------------------------
# Core
# -----------------------------------------------------------------------------
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# DATABASE_URL is provided by docker-compose: postgresql+psycopg2://superset:...@postgres:5432/superset
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg2://superset:superset@postgres:5432/superset",
)

# Behind Caddy TLS terminator: enforce cookie flags explicitly while Talisman is off.
TALISMAN_ENABLED = False
SESSION_COOKIE_SECURE = True
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"

WTF_CSRF_ENABLED = True
# CSRF exemption for SQL Lab and dashboard JSON endpoints handled by Superset defaults.

# Row limits to keep dashboards responsive on a single-node setup.
ROW_LIMIT = 50000
SQL_MAX_ROW = 100000
SUPERSET_WEBSERVER_TIMEOUT = 300


# -----------------------------------------------------------------------------
# Redis (cache + Celery)
# -----------------------------------------------------------------------------
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))
REDIS_DB = int(os.environ.get("REDIS_DB", 2))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD", "")

_REDIS_AUTH = f":{REDIS_PASSWORD}@" if REDIS_PASSWORD else ""
REDIS_URL = f"redis://{_REDIS_AUTH}{REDIS_HOST}:{REDIS_PORT}/{REDIS_DB}"


CACHE_CONFIG: dict[str, Any] = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 60 * 60,  # 1 hour
    "CACHE_KEY_PREFIX": "superset_cache_",
    "CACHE_REDIS_HOST": REDIS_HOST,
    "CACHE_REDIS_PORT": REDIS_PORT,
    "CACHE_REDIS_DB": REDIS_DB,
    "CACHE_REDIS_PASSWORD": REDIS_PASSWORD or None,
}

DATA_CACHE_CONFIG: dict[str, Any] = {
    **CACHE_CONFIG,
    "CACHE_DEFAULT_TIMEOUT": 60 * 60 * 24,  # 24 hours for chart data
    "CACHE_KEY_PREFIX": "superset_data_cache_",
}

# Keep filter/explore state TTL bounded to 24h so anonymous Public filter_state
# writes cannot accumulate for 7 days inside the shared 128 MiB Redis instance.
FILTER_STATE_CACHE_CONFIG: dict[str, Any] = {
    **CACHE_CONFIG,
    "CACHE_DEFAULT_TIMEOUT": 60 * 60 * 24,
    "CACHE_KEY_PREFIX": "superset_filter_cache_",
}

EXPLORE_FORM_DATA_CACHE_CONFIG: dict[str, Any] = {
    **CACHE_CONFIG,
    "CACHE_DEFAULT_TIMEOUT": 60 * 60 * 24,
    "CACHE_KEY_PREFIX": "superset_explore_form_cache_",
}


# -----------------------------------------------------------------------------
# Async query results (SQL Lab)
# -----------------------------------------------------------------------------
class CeleryConfig:
    broker_url = REDIS_URL
    result_backend = REDIS_URL
    broker_connection_retry_on_startup = True
    imports = ("superset.sql_lab", "superset.tasks.scheduler")
    worker_prefetch_multiplier = 1
    task_acks_late = True
    task_annotations = {
        "sql_lab.get_sql_results": {"rate_limit": "100/s"},
    }
    beat_schedule: dict[str, Any] = {
        # No scheduled tasks by default; alerts/reports register their own schedule.
    }


CELERY_CONFIG = CeleryConfig

RESULTS_BACKEND = RedisCache(
    host=REDIS_HOST,
    port=REDIS_PORT,
    key_prefix="superset_results_",
    db=REDIS_DB,
    password=REDIS_PASSWORD or None,
)


# -----------------------------------------------------------------------------
# Feature flags
# -----------------------------------------------------------------------------
FEATURE_FLAGS: dict[str, bool] = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "ALERT_REPORTS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ENABLE_TEMPLATE_PROCESSING": True,
}


# -----------------------------------------------------------------------------
# SQL Lab
# -----------------------------------------------------------------------------
SQLLAB_TIMEOUT = 300
SQLLAB_ASYNC_TIME_LIMIT_SEC = 600


# -----------------------------------------------------------------------------
# Logging
# -----------------------------------------------------------------------------
ENABLE_TIME_ROTATE = True
LOG_LEVEL = os.environ.get("SUPERSET_LOG_LEVEL", "INFO")


import re as _re

_FALSY_FORCE_STRINGS = frozenset(
    {"", "0", "false", "f", "no", "n", "off", "null", "none"}
)
_GUEST_CHART_DATA_PATH_RE = _re.compile(
    r"^/(?:api/v1/chart/(?:\d+/)?data(?:/|$)|superset/explore_json(?:/|$))"
)


def _is_truthy_force(val: Any) -> bool:
    """Fail-closed check aligned with Marshmallow fields.Boolean & Python truthiness."""
    if val is None or val is False:
        return False
    if val is True:
        return True
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        return val.strip().lower() not in _FALSY_FORCE_STRINGS
    return True


def _payload_requests_force(obj: Any, _depth: int = 0) -> bool:
    """Check top-level ``force``, nested ``form_data``, and ``queries[*].force``."""
    if _depth > 3 or not isinstance(obj, dict):
        return False
    if _is_truthy_force(obj.get("force")):
        return True
    queries = obj.get("queries")
    if isinstance(queries, list):
        for q in queries:
            if isinstance(q, dict) and _is_truthy_force(q.get("force")):
                return True
    nested_fd = obj.get("form_data")
    if isinstance(nested_fd, dict) and _payload_requests_force(nested_fd, _depth + 1):
        return True
    if isinstance(nested_fd, str) and nested_fd.strip():
        import json as _json

        try:
            parsed = _json.loads(nested_fd)
        except ValueError:
            return True
        if _payload_requests_force(parsed, _depth + 1):
            return True
    return False


# -----------------------------------------------------------------------------
# Session persistence & anonymous cache-bypass guard:
#   1) Persist browser sessions (7d) only for authenticated users (not bots/guests).
#   2) Prevent unauthenticated Public guests from passing `force=true` on chart
#      data endpoints (via JSON body, query args, urlencoded/multipart form_data,
#      nested queries[*].force, or // path variants) to bypass Redis cache.
# -----------------------------------------------------------------------------
def FLASK_APP_MUTATOR(app):
    import json as _json
    import re as _re

    from flask import abort, g, request, session

    @app.before_request
    def _enforce_session_and_guest_cache_guard() -> None:
        user = getattr(g, "user", None)
        is_anon = user is None or bool(getattr(user, "is_anonymous", True))
        if not is_anon:
            session.permanent = True
            return

        norm_path = _re.sub(r"/+", "/", request.path or "/")
        if _GUEST_CHART_DATA_PATH_RE.match(norm_path):
            if _is_truthy_force(request.args.get("force")) or _is_truthy_force(
                request.form.get("force")
            ):
                abort(403)
            for raw_fd in (request.args.get("form_data"), request.form.get("form_data")):
                if isinstance(raw_fd, str) and raw_fd.strip():
                    try:
                        parsed_fd = _json.loads(raw_fd)
                    except ValueError:
                        abort(400)
                    if _payload_requests_force(parsed_fd):
                        abort(403)
            try:
                payload = request.get_json(force=True, silent=True)
            except TypeError:
                payload = request.get_json(silent=True)
            if isinstance(payload, dict) and _payload_requests_force(payload):
                abort(403)


# -----------------------------------------------------------------------------
# Гость без логина (#1570): роль Public для анонимных запросов — просмотр
# дашбордов с лендинга football.<домен>. Права роли выдаёт
# create_public_role.py (шаг 6 bootstrap.sh) и только их. PUBLIC_ROLE_LIKE
# намеренно НЕ задан: `superset init` скопировал бы в Public всю Gamma,
# включая сохранение чартов/дашбордов и Explore.
# -----------------------------------------------------------------------------
AUTH_ROLE_PUBLIC = "Public"


# -----------------------------------------------------------------------------
# SSO через Keycloak (docs/design/analyst-access.md, фаза 7).
# SUPERSET_OAUTH_ENABLED=true  -> AUTH_OAUTH: analysts = Gamma+sql_lab+analyst_data,
#                                 platform-admins = Admin, авторегистрация
# иначе                        -> обычная форма логина (локальный admin)
# Break-glass: SUPERSET_OAUTH_ENABLED=false в .env + пересоздать superset.
# FAB >= 4.3 нативно знает провайдера keycloak (role_keys = groups из userinfo).
# -----------------------------------------------------------------------------
if os.environ.get("SUPERSET_OAUTH_ENABLED", "").lower() == "true":
    from flask_appbuilder.security.manager import AUTH_OAUTH

    _ISSUER = os.environ["OIDC_ISSUER"]

    AUTH_TYPE = AUTH_OAUTH
    OAUTH_PROVIDERS = [
        {
            "name": "keycloak",
            "icon": "fa-key",
            "token_key": "access_token",
            "remote_app": {
                "client_id": "superset",
                "client_secret": os.environ["SUPERSET_OIDC_CLIENT_SECRET"],
                # discovery обязателен: без jwks_uri authlib падает на id_token
                "server_metadata_url": f"{_ISSUER}/.well-known/openid-configuration",
                "api_base_url": f"{_ISSUER}/protocol/",
                "client_kwargs": {"scope": "openid email profile groups"},
            },
        }
    ]

    AUTH_USER_REGISTRATION = True
    AUTH_USER_REGISTRATION_ROLE = "Gamma"
    AUTH_ROLES_SYNC_AT_LOGIN = True
    AUTH_ROLES_MAPPING = {
        "analysts": ["Gamma", "sql_lab", "analyst_data"],
        # «Простые» юзеры: дашборды без SQL Lab (и без Jupyter/Airflow —
        # группа viewers не входит в allowed_groups/маппинги этих сервисов)
        "viewers": ["Gamma", "analyst_data"],
        "platform-admins": ["Admin"],
    }

    # За Caddy: доверять X-Forwarded-*, иначе redirect_uri будет http://
    ENABLE_PROXY_FIX = True
