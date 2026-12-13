"""Unit tests for UI/perimeter Compose hardening and L7 JupyterHub Docker proxy."""

from __future__ import annotations

import http.client
import importlib.util
import json
import os
from pathlib import Path
import socket
import socketserver
import subprocess
import tempfile
import threading
from typing import Any

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[3]
COMPOSE_PATH = ROOT / "compose.yaml"
PROXY_SCRIPT = ROOT / "scripts" / "jupyterhub_docker_proxy.py"
COMPOSE_WRAPPER = ROOT / "scripts" / "compose.sh"
S3_IDENTITY_VALIDATOR = ROOT / "scripts" / "validate_seaweedfs_s3_identity_config.py"


def _load_compose() -> dict[str, Any]:
    return yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))


def _load_proxy_module():
    spec = importlib.util.spec_from_file_location("jupyterhub_docker_proxy", PROXY_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _pids_limit(svc: dict[str, Any]) -> int:
    return int(svc["deploy"]["resources"]["limits"]["pids"])


@pytest.mark.unit
class TestPerimeterUiComposeHardening:
    def test_airflow_webserver_drops_s3_trino_proxy_secrets_and_storage_network(self) -> None:
        compose = _load_compose()
        web = compose["services"]["airflow-webserver"]

        assert web["cap_add"] == []
        assert set(web["networks"]) == {"frontend", "backend"}
        assert "storage" not in web["networks"]
        assert _pids_limit(web) == 4096
        assert web["logging"]["driver"] == "json-file"
        assert "no-new-privileges:true" in web["security_opt"]

        env = web["environment"]
        for forbidden in (
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY",
            "WHOSCORED_RAW_S3_ACCESS_KEY",
            "WHOSCORED_RAW_S3_SECRET_KEY",
            "TRINO_PASSWORD",
            "TRINO_SRC_FOTMOB_PASSWORD",
            "SOFASCORE_PROXY_CONTROL_TOKEN",
            "PROXY_FILTER_CONTROL_TOKEN",
            "FBREF_PROXY_CONTROL_TOKEN",
            "TM_PROXY_CONTROL_TOKEN",
            "TM_BACKFILL_PROXY_CONTROL_TOKEN",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_CHAT_ID",
        ):
            assert forbidden not in env, f"airflow-webserver leaked {forbidden}"

        assert env["SOFASCORE_REGISTRY_PATH"] == "/opt/airflow/configs/sofascore/tournaments.json"
        volumes = web["volumes"]
        assert all("proxys.txt" not in str(v) for v in volumes)
        assert "./transform:/opt/airflow/transform:ro" in volumes

    def test_caddy_runs_unprivileged_read_only_with_minimal_execve_file_cap(self) -> None:
        caddy = _load_compose()["services"]["caddy"]
        assert caddy["user"] == "65534:65534"
        assert caddy["read_only"] is True
        assert caddy["cap_drop"] == ["ALL"]
        # /usr/bin/caddy carries file capability cap_net_bind_service=ep; Linux kernel
        # bprm_caps_from_vfs_caps() requires fP in cap_bset for execve to succeed.
        assert caddy["cap_add"] == ["NET_BIND_SERVICE"]
        assert "net.ipv4.ip_unprivileged_port_start=80" in caddy["sysctls"]
        assert _pids_limit(caddy) == 4096
        assert caddy["memswap_limit"] == "256M"
        assert caddy["logging"]["options"]["max-size"] == "50m"
        assert any(str(t).startswith("/tmp:rw,noexec,nosuid,nodev") for t in caddy["tmpfs"])

    def test_keycloak_realm_bind_disables_create_host_path(self) -> None:
        kc = _load_compose()["services"]["keycloak"]
        assert _pids_limit(kc) == 4096
        assert kc["memswap_limit"] == "1G"
        assert kc["logging"]["driver"] == "json-file"
        mounts = [
            m
            for m in kc["volumes"]
            if isinstance(m, dict)
            and m.get("target") == "/opt/keycloak/data/import/realm-football.json"
        ]
        assert len(mounts) == 1
        assert mounts[0]["type"] == "bind"
        assert mounts[0]["read_only"] is True
        assert mounts[0]["bind"]["create_host_path"] is False

    def test_jupyterhub_uses_l7_docker_proxy_without_direct_docker_sock(self) -> None:
        compose = _load_compose()
        services = compose["services"]
        hub = services["jupyterhub"]
        proxy = services["jupyterhub-docker-proxy"]

        assert all("docker.sock" not in str(v) for v in hub["volumes"])
        assert hub["environment"]["DOCKER_HOST"] == "tcp://jupyterhub-docker-proxy:2375"
        assert set(hub["networks"]) == {"frontend", "analyst", "jupyter-docker"}
        assert hub["depends_on"]["jupyterhub-docker-proxy"]["condition"] == "service_healthy"
        assert _pids_limit(hub) == 4096
        assert hub["memswap_limit"] == "512M"

        assert "@sha256:" in proxy["image"]
        assert "build" not in proxy
        assert proxy["read_only"] is True
        assert proxy["cap_drop"] == ["ALL"]
        assert "cap_add" not in proxy
        assert proxy["networks"] == ["jupyter-docker"]
        assert _pids_limit(proxy) == 256
        assert proxy["memswap_limit"] == "128M"
        sock_mounts = [
            m
            for m in proxy["volumes"]
            if isinstance(m, dict) and m.get("target") == "/var/run/docker.sock"
        ]
        assert len(sock_mounts) == 1
        assert sock_mounts[0]["read_only"] is True
        assert sock_mounts[0]["bind"]["create_host_path"] is False

    def test_opensearch_and_analyst_networks_are_isolated_and_internal(self) -> None:
        compose = _load_compose()
        services = compose["services"]
        networks = compose["networks"]

        assert services["opensearch"]["networks"] == ["openmetadata-search"]
        assert "backend" not in services["opensearch"]["networks"]
        assert set(services["openmetadata-migrate"]["networks"]) == {
            "backend",
            "openmetadata-search",
        }
        assert set(services["openmetadata-server"]["networks"]) == {
            "frontend",
            "backend",
            "openmetadata-search",
        }

        for net_key in ("analyst", "openmetadata-search", "jupyter-docker"):
            assert networks[net_key]["internal"] is True, f"{net_key} must be internal: true"

    def test_ui_and_catalog_services_drop_redundant_cap_add_and_enforce_limits(self) -> None:
        services = _load_compose()["services"]
        for name in (
            "superset",
            "superset-worker",
            "superset-beat",
            "opensearch",
            "openmetadata-migrate",
            "openmetadata-server",
            "openmetadata-ingestion",
        ):
            svc = services[name]
            assert svc["cap_drop"] == ["ALL"], f"{name} missing cap_drop ALL"
            assert "cap_add" not in svc, f"{name} still has cap_add"
            assert "no-new-privileges:true" in svc["security_opt"]
            assert _pids_limit(svc) >= 256
            assert svc["logging"]["driver"] == "json-file"

        assert services["superset"]["depends_on"]["redis"]["condition"] == "service_healthy"
        assert (
            services["superset-worker"]["depends_on"]["redis"]["condition"]
            == "service_healthy"
        )
        assert (
            services["superset-worker"]["deploy"]["resources"]["limits"]["memory"]
            == "1536M"
        )
        assert services["superset-worker"]["memswap_limit"] == "1536M"

        for om_name in ("openmetadata-migrate", "openmetadata-server"):
            om_env = services[om_name]["environment"]
            assert om_env["AUTHENTICATION_RESPONSE_TYPE"] == "${OM_AUTH_RESPONSE_TYPE:-code}"
            assert (
                om_env["AUTHENTICATION_ENABLE_SELF_SIGNUP"]
                == "${OM_AUTH_ENABLE_SELF_SIGNUP:-false}"
            )
            assert (
                om_env["AUTHENTICATION_JWT_PRINCIPAL_CLAIMS"]
                == "${OM_AUTH_PRINCIPAL_CLAIMS:-[preferred_username,email,sub]}"
            )
            assert "/etc/openmetadata/jwtkeys/private_key.der" in om_env["RSA_PRIVATE_KEY_FILE_PATH"]
            assert "Gb389a-9f76-gdjs-a92j-0242bk94356" not in om_env["JWT_KEY_ID"]

    def test_compose_wrapper_rejects_one_off_exec_and_run_on_docker_proxy(self) -> None:
        for args in (
            ("exec", "jupyterhub-docker-proxy", "sh"),
            ("run", "--rm", "jupyterhub-docker-proxy", "python3", "-c", "print(1)"),
        ):
            proc = subprocess.run(
                ["bash", str(COMPOSE_WRAPPER), *args],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 78
            assert "jupyterhub-docker-proxy" in proc.stderr

    def test_s3_identity_validator_accepts_credential_free_webserver_and_rejects_drift(
        self, tmp_path: Path
    ) -> None:
        secret_dir = tmp_path / "s3"
        secret_dir.mkdir(mode=0o700)
        cfg = secret_dir / "s3.config.json"
        cfg.write_text(
            json.dumps(
                {
                    "identities": [
                        {
                            "name": "platform-admin",
                            "credentials": [
                                {"accessKey": "admin-ak", "secretKey": "admin-sk"}
                            ],
                            "actions": ["Admin"],
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        cfg.chmod(0o600)
        mount = {
            "type": "bind",
            "source": str(cfg),
            "target": "/etc/seaweedfs/s3.config.json",
            "read_only": True,
        }
        s3_env = {
            "S3_ACCESS_KEY": "admin-ak",
            "S3_SECRET_KEY": "admin-sk",
            "ICEBERG_WAREHOUSE": "football",
        }
        base_model = {
            "services": {
                "seaweedfs": {"volumes": [mount]},
                "seaweedfs-s3": {"volumes": [mount]},
                "airflow-init": {"environment": dict(s3_env)},
                "airflow-scheduler": {"environment": dict(s3_env)},
                "airflow-webserver": {"environment": {"OIDC_ISSUER": "https://auth.example"}},
                "trino": {
                    "environment": {
                        "S3_ACCESS_KEY": "admin-ak",
                        "S3_SECRET_KEY": "admin-sk",
                    }
                },
            }
        }
        ok = subprocess.run(
            ["python3", str(S3_IDENTITY_VALIDATOR)],
            input=json.dumps(base_model),
            text=True,
            capture_output=True,
            check=False,
        )
        assert ok.returncode == 0, ok.stderr

        # Rogue or backup S3 credentials on airflow-webserver must fail closed.
        bad_model = json.loads(json.dumps(base_model))
        bad_model["services"]["airflow-webserver"]["environment"]["S3_ACCESS_KEY"] = "rogue-ak"
        bad_model["services"]["airflow-webserver"]["environment"]["S3_SECRET_KEY"] = "rogue-sk"
        bad = subprocess.run(
            ["python3", str(S3_IDENTITY_VALIDATOR)],
            input=json.dumps(bad_model),
            text=True,
            capture_output=True,
            check=False,
        )
        assert bad.returncode != 0
        assert "disagree on active S3 identity" in bad.stderr


class _FakeDockerDaemonHandler(socketserver.StreamRequestHandler):
    """Minimal HTTP/1.1 fake Docker daemon listening on a local AF_UNIX socket."""

    JUPYTER_HEX_ID = "a" * 64
    POSTGRES_HEX_ID = "b" * 64

    def handle(self) -> None:
        req_line = self.rfile.readline().decode("utf-8", errors="replace").strip()
        if not req_line:
            return
        method, path, _ = req_line.split(" ", 2)
        content_length = 0
        while True:
            hdr = self.rfile.readline().decode("utf-8", errors="replace")
            if hdr in ("\r\n", "\n", ""):
                break
            if hdr.lower().startswith("content-length:"):
                content_length = int(hdr.split(":", 1)[1].strip())
        raw_body = self.rfile.read(content_length) if content_length else b""

        status, payload = self._route(method, path, raw_body)
        encoded = (
            payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        )
        ctype = "text/plain" if isinstance(payload, bytes) else "application/json"
        resp = (
            f"HTTP/1.1 {status} OK\r\n"
            f"Content-Type: {ctype}\r\n"
            f"Content-Length: {len(encoded)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        if method != "HEAD":
            resp += encoded
        self.wfile.write(resp)

    def _route(self, method: str, path: str, raw_body: bytes) -> tuple[int, Any]:
        clean = path.split("?", 1)[0]
        if clean.startswith("/v1."):
            clean = "/" + clean.split("/", 2)[2]
        if clean == "/_ping":
            return 200, b"OK"
        if clean in ("/version", "/info"):
            return 200, {"ApiVersion": "1.45"}
        if clean.startswith("/images/") and clean.endswith("/json"):
            return 200, {"Id": "sha256:" + "c" * 64}
        if clean == "/networks":
            return 200, [{"Name": "dp-analyst"}, {"Name": "dp-storage"}]
        if clean.startswith("/networks/"):
            return 200, {"Name": "dp-analyst"}
        if clean.startswith("/volumes/create") and method == "POST":
            body = json.loads(raw_body.decode("utf-8") or "{}")
            return 201, {"Name": body.get("Name"), "Driver": "local"}
        if clean == "/volumes":
            return 200, {
                "Volumes": [
                    {"Name": "jupyterhub-user-alice"},
                    {"Name": "postgres_data"},
                ]
            }
        if clean.startswith("/volumes/"):
            return 200, {"Name": "jupyterhub-user-alice"}
        if clean == "/containers/json":
            return 200, [
                {"Id": self.JUPYTER_HEX_ID, "Names": ["/jupyter-alice"]},
                {"Id": self.POSTGRES_HEX_ID, "Names": ["/postgres"]},
            ]
        if clean == "/containers/create" and method == "POST":
            return 201, {"Id": self.JUPYTER_HEX_ID, "Warnings": []}
        if clean in (
            "/containers/jupyter-alice/json",
            f"/containers/{self.JUPYTER_HEX_ID}/json",
        ):
            return 200, {"Id": self.JUPYTER_HEX_ID, "Name": "/jupyter-alice"}
        if clean in (
            "/containers/postgres/json",
            f"/containers/{self.POSTGRES_HEX_ID}/json",
        ):
            return 200, {
                "Id": self.POSTGRES_HEX_ID,
                "Name": "/postgres",
                "Config": {"Env": ["POSTGRES_PASSWORD=TOP_SECRET"]},
            }
        if clean.startswith("/containers/jupyter-missing/"):
            return 404, {"message": "No such container"}
        if clean.startswith(("/containers/jupyter-alice", f"/containers/{self.JUPYTER_HEX_ID}")):
            return (204, b"") if method in ("POST", "DELETE") else (200, b"logs")
        return 500, {"message": f"unexpected upstream reach: {method} {path}"}


class _UnixDaemonServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


@pytest.fixture()
def proxy_endpoint():
    mod = _load_proxy_module()
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="dpf-jproxy-") as sock_dir:
        sock_path = os.path.join(sock_dir, "docker.sock")
        daemon = _UnixDaemonServer(sock_path, _FakeDockerDaemonHandler)
        daemon_thread = threading.Thread(target=daemon.serve_forever, daemon=True)
        daemon_thread.start()

        proxy = mod.DockerSocketProxyServer(
            ("127.0.0.1", 0),
            sock_path,
            allowed_image="data-platform/jupyter-singleuser:latest",
            allowed_network="dp-analyst",
        )
        proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        proxy_thread.start()
        host, port = proxy.server_address
        try:
            yield host, port
        finally:
            proxy.shutdown()
            proxy.server_close()
            daemon.shutdown()
            daemon.server_close()


def _req(
    endpoint: tuple[str, int],
    method: str,
    path: str,
    payload: Any | None = None,
) -> tuple[int, bytes]:
    conn = http.client.HTTPConnection(endpoint[0], endpoint[1], timeout=5)
    try:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if body is not None else {}
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def _valid_create_payload(**host_overrides: Any) -> dict[str, Any]:
    host_cfg: dict[str, Any] = {
        "AutoRemove": True,
        "NetworkMode": "dp-analyst",
        "Binds": [
            "jupyterhub-user-alice:/home/jovyan/work:rw",
            "jupyterhub-examples:/home/jovyan/work/examples:ro",
        ],
        "CapDrop": ["ALL"],
        "CapAdd": [],
        "SecurityOpt": ["no-new-privileges:true"],
        "PidsLimit": 512,
        "Memory": 1073741824,
        "MemorySwap": 1073741824,
        "CpuPeriod": 100000,
        "CpuQuota": 100000,
        "Links": [],
        "Mounts": [],
    }
    host_cfg.update(host_overrides)
    return {
        "Image": "data-platform/jupyter-singleuser:latest",
        "User": None,
        "Runtime": None,
        "Healthcheck": None,
        "MacAddress": None,
        "HostConfig": host_cfg,
        "NetworkingConfig": {"EndpointsConfig": {"dp-analyst": {}}},
    }


@pytest.mark.unit
class TestJupyterHubDockerSocketProxy:
    def test_allows_dockerspawner_lifecycle_and_filters_container_list(
        self, proxy_endpoint: tuple[str, int]
    ) -> None:
        status, raw = _req(proxy_endpoint, "GET", "/_ping")
        assert status == 200 and raw == b"OK"

        status, _ = _req(proxy_endpoint, "GET", "/v1.45/version")
        assert status == 200

        status, _ = _req(
            proxy_endpoint,
            "GET",
            "/v1.45/images/data-platform%2Fjupyter-singleuser%3Alatest/json",
        )
        assert status == 200

        status, raw = _req(proxy_endpoint, "GET", "/networks")
        assert status == 200 and json.loads(raw.decode("utf-8")) == [{"Name": "dp-analyst"}]

        status, _ = _req(proxy_endpoint, "GET", "/networks/dp-analyst")
        assert status == 200

        status, raw = _req(proxy_endpoint, "GET", "/volumes")
        assert status == 200 and json.loads(raw.decode("utf-8"))["Volumes"] == [
            {"Name": "jupyterhub-user-alice"}
        ]

        status, _ = _req(
            proxy_endpoint,
            "POST",
            "/volumes/create",
            {"Name": "jupyterhub-user-alice", "Driver": "local"},
        )
        assert status == 201

        status, raw = _req(proxy_endpoint, "GET", "/containers/json?all=1")
        assert status == 200
        items = json.loads(raw.decode("utf-8"))
        assert [c["Names"] for c in items] == [["/jupyter-alice"]]

        status, _ = _req(
            proxy_endpoint,
            "POST",
            "/containers/create?name=jupyter-alice",
            _valid_create_payload(),
        )
        assert status == 201

        hex_id = _FakeDockerDaemonHandler.JUPYTER_HEX_ID
        for method, target, expected in (
            ("GET", "/containers/jupyter-alice/json", 200),
            ("GET", f"/containers/{hex_id}/json", 200),
            ("POST", f"/containers/{hex_id}/start", 204),
            ("POST", "/containers/jupyter-alice/stop", 204),
            ("DELETE", f"/containers/{hex_id}?v=0", 204),
            ("GET", "/containers/jupyter-missing/json", 404),
        ):
            st, _ = _req(proxy_endpoint, method, target)
            assert st == expected, f"{method} {target} -> {st}"

    def test_blocks_non_jupyter_containers_by_name_and_hex_id_without_secret_leak(
        self, proxy_endpoint: tuple[str, int]
    ) -> None:
        pg_hex = _FakeDockerDaemonHandler.POSTGRES_HEX_ID
        for method, target in (
            ("GET", "/containers/postgres/json"),
            ("GET", f"/containers/{pg_hex}/json"),
            ("POST", "/containers/postgres/stop"),
            ("POST", f"/containers/{pg_hex}/kill"),
            ("DELETE", "/containers/postgres"),
            ("DELETE", f"/containers/{pg_hex}"),
        ):
            status, body = _req(proxy_endpoint, method, target)
            assert status == 403, f"{method} {target} returned {status}"
            assert b"TOP_SECRET" not in body

    @pytest.mark.parametrize(
        ("query", "payload"),
        [
            ("name=postgres-evil", _valid_create_payload()),
            ("name=jupyter-alice", {**_valid_create_payload(), "Image": "alpine:3.20"}),
            ("name=jupyter-alice", {**_valid_create_payload(), "User": "0:0"}),
            ("name=jupyter-alice", {**_valid_create_payload(), "User": "root"}),
            ("name=jupyter-alice", {**_valid_create_payload(), "Runtime": "nvidia"}),
            ("name=jupyter-alice", _valid_create_payload(Privileged=True)),
            ("name=jupyter-alice", _valid_create_payload(privileged=True)),
            ("name=jupyter-alice", _valid_create_payload(VolumesFrom=["jupyterhub-docker-proxy:rw"])),
            ("name=jupyter-alice", _valid_create_payload(Binds=["/:/host:rw"])),
            ("name=jupyter-alice", _valid_create_payload(Binds=["jupyterhub-user-alice:/home/jovyan/../../etc:rw"])),
            ("name=jupyter-alice", _valid_create_payload(Binds=["jupyterhub-user-alice:/home/jovyan_evil:rw"])),
            ("name=jupyter-alice", _valid_create_payload(Binds=["jupyterhub-examples:/home/jovyan/work/examples:rw"])),
            (
                "name=jupyter-alice",
                _valid_create_payload(
                    Mounts=[{"Type": "bind", "Source": "/", "Target": "/home/jovyan/root"}]
                ),
            ),
            ("name=jupyter-alice", _valid_create_payload(NetworkMode="host")),
            ("name=jupyter-alice", _valid_create_payload(NetworkMode="dp-storage")),
            ("name=jupyter-alice", _valid_create_payload(PidMode="host")),
            ("name=jupyter-alice", _valid_create_payload(MaskedPaths=[])),
            ("name=jupyter-alice", _valid_create_payload(CapDrop=[])),
            ("name=jupyter-alice", _valid_create_payload(CapAdd=["SYS_ADMIN"])),
            ("name=jupyter-alice", _valid_create_payload(SecurityOpt=[])),
            ("name=jupyter-alice", _valid_create_payload(SecurityOpt=["no-new-privileges:true", "apparmor=unconfined"])),
            ("name=jupyter-alice", _valid_create_payload(PidsLimit=0)),
            ("name=jupyter-alice", _valid_create_payload(PidsLimit=99999)),
            ("name=jupyter-alice", _valid_create_payload(Memory=0)),
            ("name=jupyter-alice", _valid_create_payload(MemorySwap=-1)),
            (
                "name=jupyter-alice",
                _valid_create_payload(PortBindings={"8888/tcp": [{"HostPort": "8888"}]}),
            ),
        ],
    )
    def test_blocks_privileged_and_escape_container_create_payloads(
        self, proxy_endpoint: tuple[str, int], query: str, payload: dict[str, Any]
    ) -> None:
        status, _ = _req(proxy_endpoint, "POST", f"/containers/create?{query}", payload)
        assert status == 403

    def test_blocks_volume_driver_bind_escape_exec_and_smuggled_paths(
        self, proxy_endpoint: tuple[str, int]
    ) -> None:
        status, _ = _req(
            proxy_endpoint,
            "POST",
            "/volumes/create",
            {
                "Name": "jupyterhub-user-alice",
                "Driver": "local",
                "DriverOpts": {"type": "none", "o": "bind", "device": "/"},
            },
        )
        assert status == 403

        for method, path in (
            ("POST", "/containers/jupyter-alice/exec"),
            ("GET", "/containers/jupyter-alice/archive?path=/etc/passwd"),
            ("POST", "/commit?container=jupyter-alice"),
            ("GET", "/images/postgres:16/json"),
            ("GET", "/networks/dp-storage"),
            ("GET", "/volumes/postgres_data"),
            ("GET", "/v1.45//containers/json"),
            ("GET", "/containers/jupyter-alice;exec/json"),
            ("GET", "/containers/%2e%2e/version"),
        ):
            st, _ = _req(proxy_endpoint, method, path)
            assert st == 403, f"expected 403 for {method} {path}, got {st}"

        # Go case-folded duplicate JSON keys and chunked Transfer-Encoding must fail closed (400).
        with socket.create_connection(proxy_endpoint, timeout=5) as dup_sock:
            bad_json = b'{"Name":"jupyterhub-user-alice","Driver":"local","driveropts":{"o":"bind","device":"/"}}'
            dup_sock.sendall(
                b"POST /volumes/create HTTP/1.1\r\nHost: localhost\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(bad_json)}\r\nConnection: close\r\n\r\n".encode("ascii")
                + bad_json
            )
            dup_resp = dup_sock.recv(1024).decode("utf-8", errors="replace")
        assert dup_resp.startswith(("HTTP/1.1 403 ", "HTTP/1.1 400 ")), dup_resp

        with socket.create_connection(proxy_endpoint, timeout=5) as te_sock:
            te_sock.sendall(
                b"POST /volumes/create HTTP/1.1\r\nHost: localhost\r\n"
                b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n0\r\n\r\n"
            )
            te_resp = te_sock.recv(1024).decode("utf-8", errors="replace")
        assert te_resp.startswith("HTTP/1.1 400 "), te_resp

        # Python http.client strips leading '//' before sending; test raw wire '//' directly.
        with socket.create_connection(proxy_endpoint, timeout=5) as raw_sock:
            raw_sock.sendall(
                b"GET //containers/json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            wire_resp = raw_sock.recv(1024).decode("utf-8", errors="replace")
        assert wire_resp.startswith("HTTP/1.1 403 "), wire_resp
