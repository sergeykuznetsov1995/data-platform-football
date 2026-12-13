"""Unit tests for Airflow SSO RBAC, Superset cookies/cache guard, JupyterHub spawner,
Keycloak realm template/scripts, OpenMetadata key guards, and Postgres init script.
"""

from __future__ import annotations

import importlib.util
import json
import os
import stat
import subprocess
import sys
import textwrap
import types
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[3]
AIRFLOW_WEBSERVER_CFG = ROOT / "configs" / "airflow" / "webserver_config.py"
SUPERSET_CFG = ROOT / "configs" / "superset" / "superset_config.py"
JUPYTERHUB_CFG = ROOT / "configs" / "jupyterhub" / "jupyterhub_config.py"
SINGLEUSER_DOCKERFILE = ROOT / "docker" / "images" / "jupyter-singleuser" / "Dockerfile"
REALM_TEMPLATE = ROOT / "configs" / "keycloak" / "realm-football.json.example"
RENDER_REALM_SCRIPT = ROOT / "scripts" / "render_keycloak_realm.py"
GEN_OM_KEYS_SCRIPT = ROOT / "scripts" / "gen_om_jwt_keys.sh"
OM_APPLY_SECURITY_SCRIPT = ROOT / "scripts" / "om_apply_security_config.py"
ONBOARD_SCRIPT = ROOT / "scripts" / "onboard_user.sh"
PG_INIT_SCRIPT = ROOT / "docker" / "images" / "postgres" / "init-databases.sh"

pytestmark = pytest.mark.unit


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class TestAirflowWebserverSsoGate:
    def _import_webserver_cfg(self, monkeypatch: pytest.MonkeyPatch, oauth_enabled: bool):
        fab_pkg = types.ModuleType("flask_appbuilder")
        fab_sec = types.ModuleType("flask_appbuilder.security")
        fab_mgr = types.ModuleType("flask_appbuilder.security.manager")
        fab_mgr.AUTH_DB = 1
        fab_mgr.AUTH_OAUTH = 4
        monkeypatch.setitem(sys.modules, "flask_appbuilder", fab_pkg)
        monkeypatch.setitem(sys.modules, "flask_appbuilder.security", fab_sec)
        monkeypatch.setitem(sys.modules, "flask_appbuilder.security.manager", fab_mgr)

        class _FakeBaseSM:
            def find_role(self, name: str):
                return f"Role({name})"

            def auth_user_oauth(self, userinfo: dict[str, Any]):
                return {"user": userinfo["username"], "roles": self._oauth_calculate_user_roles(userinfo)}

        af_www = types.ModuleType("airflow.www")
        af_sec = types.ModuleType("airflow.www.security")
        af_sec.AirflowSecurityManager = _FakeBaseSM
        monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
        monkeypatch.setitem(sys.modules, "airflow.www", af_www)
        monkeypatch.setitem(sys.modules, "airflow.www.security", af_sec)

        monkeypatch.setenv("AIRFLOW_OAUTH_ENABLED", "true" if oauth_enabled else "false")
        monkeypatch.setenv("OIDC_ISSUER", "https://auth.example.test/realms/football")
        monkeypatch.setenv("AIRFLOW_OIDC_CLIENT_SECRET", "test-secret")
        return _load_module(AIRFLOW_WEBSERVER_CFG, f"_test_af_web_{oauth_enabled}")

    def test_viewers_and_groupless_users_are_denied_login(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg = self._import_webserver_cfg(monkeypatch, oauth_enabled=True)
        assert cfg.SESSION_COOKIE_SECURE is True
        assert cfg.SESSION_COOKIE_HTTPONLY is True
        assert cfg.SESSION_COOKIE_SAMESITE == "Lax"
        assert "groups" in cfg.OAUTH_PROVIDERS[0]["remote_app"]["client_kwargs"]["scope"]

        sm = cfg.SECURITY_MANAGER_CLASS()
        # Self-registered viewer MUST be rejected (None) and get 0 roles.
        assert sm.auth_user_oauth({"username": "guest1", "role_keys": ["viewers"]}) is None
        assert sm._oauth_calculate_user_roles({"username": "guest1", "role_keys": ["viewers"]}) == []
        assert sm.auth_user_oauth({"username": "nobody", "role_keys": []}) is None

        # Analysts get Viewer; platform-admins get Admin.
        analyst_res = sm.auth_user_oauth({"username": "alice", "role_keys": ["analysts", "viewers"]})
        assert analyst_res == {"user": "alice", "roles": ["Role(Viewer)"]}
        admin_res = sm.auth_user_oauth({"username": "sergey", "role_keys": ["platform-admins"]})
        assert admin_res == {"user": "sergey", "roles": ["Role(Admin)"]}

    def test_break_glass_falls_back_to_auth_db(self, monkeypatch: pytest.MonkeyPatch) -> None:
        cfg = self._import_webserver_cfg(monkeypatch, oauth_enabled=False)
        assert cfg.AUTH_TYPE == 1


class TestSupersetConfigHardening:
    def _import_superset_cfg(self, monkeypatch: pytest.MonkeyPatch):
        cachelib_mod = types.ModuleType("cachelib")
        cachelib_redis = types.ModuleType("cachelib.redis")
        cachelib_redis.RedisCache = lambda **kw: ("RedisCache", kw)
        celery_mod = types.ModuleType("celery")
        celery_sched = types.ModuleType("celery.schedules")
        celery_sched.crontab = lambda **kw: kw
        fab_mgr = types.ModuleType("flask_appbuilder.security.manager")
        fab_mgr.AUTH_OAUTH = 4

        monkeypatch.setitem(sys.modules, "cachelib", cachelib_mod)
        monkeypatch.setitem(sys.modules, "cachelib.redis", cachelib_redis)
        monkeypatch.setitem(sys.modules, "celery", celery_mod)
        monkeypatch.setitem(sys.modules, "celery.schedules", celery_sched)
        monkeypatch.setitem(sys.modules, "flask_appbuilder", types.ModuleType("flask_appbuilder"))
        monkeypatch.setitem(sys.modules, "flask_appbuilder.security", types.ModuleType("flask_appbuilder.security"))
        monkeypatch.setitem(sys.modules, "flask_appbuilder.security.manager", fab_mgr)

        monkeypatch.setenv("SUPERSET_SECRET_KEY", "test-superset-secret")
        monkeypatch.setenv("SUPERSET_OAUTH_ENABLED", "true")
        monkeypatch.setenv("SUPERSET_OIDC_CLIENT_SECRET", "test-oidc-secret")
        monkeypatch.setenv("OIDC_ISSUER", "https://auth.example.test/realms/football")
        return _load_module(SUPERSET_CFG, "_test_superset_cfg")

    def test_cookie_flags_cache_ttls_and_guest_force_refresh_block(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cfg = self._import_superset_cfg(monkeypatch)
        assert cfg.SESSION_COOKIE_SECURE is True
        assert cfg.SESSION_COOKIE_HTTPONLY is True
        assert cfg.SESSION_COOKIE_SAMESITE == "Lax"
        assert cfg.FILTER_STATE_CACHE_CONFIG["CACHE_DEFAULT_TIMEOUT"] == 86400
        assert cfg.EXPLORE_FORM_DATA_CACHE_CONFIG["CACHE_DEFAULT_TIMEOUT"] == 86400
        assert "groups" in cfg.OAUTH_PROVIDERS[0]["remote_app"]["client_kwargs"]["scope"]

        # Stub Flask to exercise FLASK_APP_MUTATOR before_request hook
        class _Abort(Exception):
            def __init__(self, code: int) -> None:
                self.code = code

        fake_flask = types.ModuleType("flask")
        fake_flask.g = types.SimpleNamespace(user=types.SimpleNamespace(is_anonymous=True))
        fake_flask.session = types.SimpleNamespace(permanent=False)
        fake_flask.request = types.SimpleNamespace(
            path="/api/v1/chart/data",
            args={},
            form={},
            is_json=True,
            get_json=lambda silent=True: {"force": True},
        )
        fake_flask.abort = lambda code: (_ for _ in ()).throw(_Abort(code))
        monkeypatch.setitem(sys.modules, "flask", fake_flask)

        hooks = []

        class _FakeApp:
            def before_request(self, fn):
                hooks.append(fn)
                return fn

        cfg.FLASK_APP_MUTATOR(_FakeApp())
        assert len(hooks) == 1
        hook = hooks[0]

        # 1. Anonymous guest sending `"force": True` on chart data is blocked with 403
        with pytest.raises(_Abort) as exc:
            hook()
        assert exc.value.code == 403
        assert fake_flask.session.permanent is False

        # 2. Anonymous guest bypass attempts via form_data JSON, queries[*].force,
        #    non-is_json body, GET /api/v1/chart/<pk>/data/?force=true, Marshmallow "t"/"y",
        #    or //api/v1/chart/data are ALL blocked with 403
        for path_val, args_val, form_val, json_val in (
            ("//api/v1/chart/data", {}, {}, {"force": True}),
            ("/api/v1/chart/42/data/", {"force": "true"}, {}, None),
            ("/api/v1/chart/42/data", {"force": "t"}, {}, None),
            ("/api/v1/chart/data", {}, {}, {"force": "t"}),
            ("/api/v1/chart/data", {}, {}, {"force": "y"}),
            ("/superset/explore_json/", {}, {"form_data": '{"slice_id":1,"force":[1]}'}, None),
            ("/api/v1/chart/data", {}, {"form_data": '{"datasource":{"id":1},"force":true}'}, None),
            ("/superset/explore_json/", {}, {"form_data": '{"slice_id":1,"force":"true"}'}, None),
            ("/api/v1/chart/data", {}, {}, {"force": False, "queries": [{"force": True}]}),
        ):
            fake_flask.request.path = path_val
            fake_flask.request.args = args_val
            fake_flask.request.form = form_val
            fake_flask.request.is_json = False
            fake_flask.request.get_json = lambda force=False, silent=True, _v=json_val: _v
            with pytest.raises(_Abort) as exc_bypass:
                hook()
            assert exc_bypass.value.code == 403

        # 3. Anonymous guest requesting cached chart data (`force: False` / saved chart `force=false`) succeeds
        fake_flask.request.path = "/api/v1/chart/42/data/"
        fake_flask.request.args = {"force": "false"}
        fake_flask.request.form = {}
        fake_flask.request.get_json = lambda force=False, silent=True: None
        hook()
        fake_flask.request.path = "/api/v1/chart/data"
        fake_flask.request.args = {}
        fake_flask.request.form = {"form_data": '{"slice_id":1,"force":false}'}
        fake_flask.request.get_json = lambda force=False, silent=True: {"force": False, "queries": [{"force": False}]}
        hook()
        assert fake_flask.session.permanent is False

        # 4. Authenticated analyst sending `"force": True` is allowed & gets permanent session
        fake_flask.g.user = types.SimpleNamespace(is_anonymous=False)
        fake_flask.request.get_json = lambda force=False, silent=True: {"force": True}
        hook()
        assert fake_flask.session.permanent is True


class TestJupyterHubConfigAndSingleuser:
    def test_spawner_enforces_extra_host_config_and_groups_scope(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        oauth_mod = types.ModuleType("oauthenticator.generic")
        oauth_mod.GenericOAuthenticator = type("GenericOAuthenticator", (), {})
        spawner_mod = types.ModuleType("dockerspawner")
        spawner_mod.DockerSpawner = type("DockerSpawner", (), {})
        monkeypatch.setitem(sys.modules, "oauthenticator", types.ModuleType("oauthenticator"))
        monkeypatch.setitem(sys.modules, "oauthenticator.generic", oauth_mod)
        monkeypatch.setitem(sys.modules, "dockerspawner", spawner_mod)

        class _Section(types.SimpleNamespace):
            pass

        config_obj = types.SimpleNamespace(
            JupyterHub=_Section(),
            GenericOAuthenticator=_Section(),
            DockerSpawner=_Section(),
        )
        env = {
            "OIDC_ISSUER": "https://auth.example.test/realms/football",
            "JUPYTER_PUBLIC_HOST": "jupyter.example.test",
            "TRINO_PUBLIC_HOST": "trino.example.test",
            "JUPYTERHUB_OIDC_CLIENT_SECRET": "jh-secret",
            "TRINO_ANALYST_SVC_PASSWORD": "ro-password",
        }
        monkeypatch.setattr(os, "environ", {**os.environ, **env})
        ns: dict[str, Any] = {"get_config": lambda: config_obj, "__name__": "_jh_cfg"}
        exec(compile(JUPYTERHUB_CFG.read_text(encoding="utf-8"), str(JUPYTERHUB_CFG), "exec"), ns)

        assert "groups" in config_obj.GenericOAuthenticator.scope
        assert config_obj.GenericOAuthenticator.allowed_groups == {"analysts", "platform-admins"}
        assert config_obj.DockerSpawner.use_internal_ip is True
        assert config_obj.DockerSpawner.extra_host_config == {
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "pids_limit": 512,
            "memswap_limit": "1G",
        }

    def test_singleuser_dockerfile_pins_packages_and_non_root_user(self) -> None:
        dockerfile = SINGLEUSER_DOCKERFILE.read_text(encoding="utf-8")
        assert "FROM quay.io/jupyter/minimal-notebook:python-3.12@sha256:" in dockerfile
        assert "1G/1cpu" in dockerfile
        assert "2G/2cpu" not in dockerfile
        for pinned in ("pandas==", "matplotlib==", "ipywidgets=="):
            assert pinned in dockerfile
        assert "USER ${NB_UID}" in dockerfile


class TestKeycloakOpenMetadataAndPostgresScripts:
    def test_realm_template_enforces_password_policy_and_disables_password_grant(
        self,
    ) -> None:
        realm = json.loads(REALM_TEMPLATE.read_text(encoding="utf-8"))
        assert realm["registrationAllowed"] is True
        assert realm["defaultGroups"] == ["/viewers"]
        assert "length(12)" in realm["passwordPolicy"]
        assert realm["bruteForceProtected"] is True
        assert realm["failureFactor"] == 5

        clients = {c["clientId"]: c for c in realm["clients"]}
        for cid, client in clients.items():
            assert client["directAccessGrantsEnabled"] is False, cid
            if cid == "trino":
                assert client["optionalClientScopes"] == ["offline_access"]
            else:
                assert "offline_access" not in client["optionalClientScopes"], cid

    def test_render_keycloak_realm_sets_0640_and_rejects_directory_target(
        self, tmp_path: Path
    ) -> None:
        mod = _load_module(RENDER_REALM_SCRIPT, "_test_render_kc")
        assert mod.KEYCLOAK_CONTAINER_GID == 0
        tpl = tmp_path / "realm.json.example"
        tpl.write_text('{"secret": "__TEST_SECRET__"}', encoding="utf-8")
        env_file = tmp_path / ".env"
        env_file.write_text("TEST_SECRET=super-secret-val\n", encoding="utf-8")

        # 1. Directory at target path (Docker auto-created mount trap) must fail closed
        dir_target = tmp_path / "dir_target.json"
        dir_target.mkdir()
        assert mod.render_realm(tpl, env_file, dir_target) == 1

        # 2. Normal file target gets 0640 atomically (zero world-readable bits, zero leftover .tmp)
        file_target = tmp_path / "realm.json"
        assert mod.render_realm(tpl, env_file, file_target) == 0
        mode = stat.S_IMODE(file_target.stat().st_mode)
        assert (mode & 0o007) == 0, f"Expected no world permissions, got {oct(mode)}"
        assert list(tmp_path.glob(".realm-football.*.tmp")) == []

    def test_gen_om_jwt_keys_sets_0640_on_private_key(self, tmp_path: Path) -> None:
        subprocess.run(["bash", "-n", str(GEN_OM_KEYS_SCRIPT)], check=True, timeout=10)
        key_dir = tmp_path / "jwtkeys"
        env = {
            **os.environ,
            "OM_JWTKEYS_DIR": str(key_dir),
            "OM_CONTAINER_GID": str(os.getgid()),
        }
        subprocess.run(["bash", str(GEN_OM_KEYS_SCRIPT)], env=env, check=True, timeout=20)
        priv_mode = stat.S_IMODE((key_dir / "private_key.der").stat().st_mode)
        dir_mode = stat.S_IMODE(key_dir.stat().st_mode)
        assert (priv_mode & 0o007) == 0, f"private_key.der must not be world-readable: {oct(priv_mode)}"
        assert (dir_mode & 0o007) == 0, f"jwtkeys dir must not be world-accessible: {oct(dir_mode)}"

    def test_om_apply_security_config_rejects_public_image_default_jwt_key(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("OM_AUTH_PROVIDER", "custom-oidc")
        monkeypatch.setenv("OM_JWT_KEY_ID", "Gb389a-9f76-gdjs-a92j-0242bk94356")
        monkeypatch.setenv("OM_RSA_PRIVATE_KEY_FILE_PATH", "/etc/openmetadata/jwtkeys/private_key.der")
        mod = _load_module(OM_APPLY_SECURITY_SCRIPT, "_test_om_apply_sec")
        with pytest.raises(SystemExit) as exc:
            mod.build_config({"authenticationConfiguration": {}, "authorizerConfiguration": {}})
        assert "Gb389a" in str(exc.value)

        # Valid custom keypair passes preflight and defaults enableSelfSignup=False & responseType=code
        monkeypatch.setenv("OM_JWT_KEY_ID", "c81e728d-9d4c-2f63-6f06-7f89cc14862c")
        cfg = mod.build_config({"authenticationConfiguration": {}, "authorizerConfiguration": {}})
        assert cfg["authenticationConfiguration"]["enableSelfSignup"] is False
        assert cfg["authenticationConfiguration"]["responseType"] == "code"

    def test_onboard_user_syncs_trino_groups_idempotently(self, tmp_path: Path) -> None:
        subprocess.run(["bash", "-n", str(ONBOARD_SCRIPT)], check=True, timeout=10)
        groups_file = tmp_path / "groups.txt"
        groups_file.write_text("# comment\nplatform-admins:sergey\n", encoding="utf-8")
        env = {
            **os.environ,
            "ONBOARD_SYNC_GROUPS_ONLY": "1",
            "TRINO_GROUPS_FILE": str(groups_file),
        }
        # Viewers must NOT be added to Trino groups.txt
        subprocess.run(["bash", str(ONBOARD_SCRIPT), "bob", "b@x.test", "viewers"], env=env, check=True)
        assert "bob" not in groups_file.read_text(encoding="utf-8")

        # Analysts and admins are added idempotently
        subprocess.run(["bash", str(ONBOARD_SCRIPT), "alice", "a@x.test", "analysts"], env=env, check=True)
        subprocess.run(["bash", str(ONBOARD_SCRIPT), "alice", "a@x.test", "analysts"], env=env, check=True)
        subprocess.run(["bash", str(ONBOARD_SCRIPT), "ops2", "o@x.test", "platform-admins"], env=env, check=True)
        lines = groups_file.read_text(encoding="utf-8").splitlines()
        assert "analysts:alice" in lines
        assert "platform-admins:sergey,ops2" in lines

    def test_postgres_init_databases_succeeds_without_legacy_hive_password(
        self, tmp_path: Path
    ) -> None:
        subprocess.run(["bash", "-n", str(PG_INIT_SCRIPT)], check=True, timeout=10)
        fake_bin = tmp_path / "bin"
        fake_bin.mkdir()
        sql_log = tmp_path / "psql.log"
        fake_psql = fake_bin / "psql"
        fake_psql.write_text(
            textwrap.dedent(
                f"""\
                #!/usr/bin/env bash
                echo "ARGS: $*" >> "{sql_log}"
                cat >> "{sql_log}"
                """
            ),
            encoding="utf-8",
        )
        fake_psql.chmod(0o755)
        env = {
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "POSTGRES_USER": "postgres",
            "POSTGRES_DB": "postgres",
            "AIRFLOW_DB_PASSWORD": "af'pw$$test",
            "SUPERSET_DB_PASSWORD": "ss-pw",
            "OPENMETADATA_DB_PASSWORD": "om-pw",
            "LAKEKEEPER_DB_PASSWORD": "lk-pw",
            "KEYCLOAK_DB_PASSWORD": "kc-pw",
        }
        subprocess.run(["bash", str(PG_INIT_SCRIPT)], env=env, check=True, timeout=15)
        logged = sql_log.read_text(encoding="utf-8")
        for db_name in ("airflow", "superset", "openmetadata", "lakekeeper", "keycloak"):
            assert f"db_name={db_name}" in logged
        assert "hive_metastore" not in logged
