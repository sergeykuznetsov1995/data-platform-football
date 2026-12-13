#!/usr/bin/env python3
"""L7 filtering HTTP-to-UNIX-socket Docker API proxy for JupyterHub DockerSpawner.

Why HAProxy / path-only proxies are insufficient:
  Allowing raw ``POST /containers/create`` without inspecting the JSON request
  body still lets a compromised JupyterHub pass ``{"HostConfig": {"Privileged":
  true, "Binds": ["/:/host:rw"]}}`` or Go case-folded ``"privileged": true`` or
  ``"VolumesFrom": ["jupyterhub-docker-proxy:rw"]`` and escape to host root, or
  call ``GET /containers/postgres/json`` to dump ``Config.Env`` secrets.

Security invariants enforced by this stdlib-only proxy:
  1. Only endpoints required by ``DockerSpawner`` are reachable; ``exec``,
     ``attach``, ``archive``, ``commit``, ``build``, ``push``, ``swarm``,
     ``plugins`` and ``secrets`` are unconditionally rejected with HTTP 403.
  2. ``GET /containers/json``, ``GET /networks``, and ``GET /volumes`` list
     responses are filtered strictly to ``jupyter-*`` containers, ``dp-analyst``,
     and ``jupyterhub-(user-*|examples)`` volumes. Per-container operations
     pre-verify on the UNIX socket that ``<ref>`` (whether name or 64-hex ID)
     is a ``jupyter-*`` container (404 passes through; non-``jupyter-*`` returns
     403 without leaking metadata or ``Config.Env``).
  3. JSON bodies reject ``Transfer-Encoding``, reject duplicate or case-folded
     duplicate keys (closing Go ``encoding/json`` case-insensitive overrides),
     enforce strict exact-case key allowlists on top-level, ``HostConfig``,
     ``NetworkingConfig`` and ``Mounts``, and are re-serialized from the
     validated Python dict before forwarding to ``dockerd``.
  4. ``POST /containers/create`` requires ``?name=jupyter-<slug>``, exact
     allowed singleuser ``Image``, non-root ``User``, ``HostConfig.NetworkMode``
     equal to ``dp-analyst``, bounded ``Memory`` (64 MiB..2 GiB) with
     ``MemorySwap == Memory``, named ``jupyterhub-*`` volumes normalized under
     ``/home/jovyan`` (with ``jupyterhub-examples`` enforced read-only),
     ``CapDrop`` containing ``ALL``, empty ``CapAdd``, allowlisted
     ``SecurityOpt`` including ``no-new-privileges:true``, and
     ``1 <= PidsLimit <= 1024``.
"""

from __future__ import annotations

import argparse
import http.client
import http.server
import json
import os
import posixpath
import re
import socket
import socketserver
import urllib.parse
from typing import Any

API_PREFIX_RE = re.compile(r"^/v[0-9]+\.[0-9]+(?=/|$)")
CONTAINER_NAME_RE = re.compile(r"^jupyter-[A-Za-z0-9._-]+$")
VOLUME_NAME_RE = re.compile(r"^jupyterhub-(?:user-[A-Za-z0-9._-]+|examples)$")
CONTAINER_ACTION_RE = re.compile(
    r"^/containers/([A-Za-z0-9._-]+)/?(json|start|stop|kill|wait|logs)?$"
)
IMAGE_JSON_RE = re.compile(r"^/images/(.+)/json$")
NETWORK_GET_RE = re.compile(r"^/networks(?:/([A-Za-z0-9._-]+))?$")
VOLUME_GET_RE = re.compile(r"^/volumes(?:/([A-Za-z0-9._-]+))?$")
MAX_JSON_BODY_BYTES = 1024 * 1024  # 1 MiB
MIN_MEMORY_BYTES = 64 * 1024 * 1024  # 64 MiB
MAX_MEMORY_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB

ALLOWED_VOLUME_CREATE_KEYS = frozenset({"Name", "Driver", "DriverOpts", "Labels"})
ALLOWED_CONTAINER_CREATE_KEYS = frozenset(
    {
        "AttachStderr",
        "AttachStdin",
        "AttachStdout",
        "Cmd",
        "Domainname",
        "Entrypoint",
        "Env",
        "ExposedPorts",
        "Healthcheck",
        "HostConfig",
        "Hostname",
        "Image",
        "Labels",
        "MacAddress",
        "NetworkDisabled",
        "NetworkingConfig",
        "OpenStdin",
        "Runtime",
        "StdinOnce",
        "StopSignal",
        "StopTimeout",
        "Tty",
        "User",
        "Volumes",
        "WorkingDir",
    }
)
ALLOWED_HOST_CONFIG_KEYS = frozenset(
    {
        "AutoRemove",
        "Binds",
        "CapAdd",
        "CapDrop",
        "CpuPeriod",
        "CpuQuota",
        "Links",
        "Memory",
        "MemorySwap",
        "Mounts",
        "NanoCpus",
        "NetworkMode",
        "PidsLimit",
        "SecurityOpt",
    }
)
ALLOWED_MOUNT_KEYS = frozenset({"Type", "Source", "Target", "ReadOnly", "VolumeOptions"})
ALLOWED_SECURITY_OPTS = frozenset(
    {
        "no-new-privileges:true",
        "no-new-privileges",
        "apparmor=docker-default",
        "seccomp=builtin",
    }
)
ALLOWED_USERS = frozenset({"", "1000", "1000:100", "jovyan", "jovyan:users"})


class DuplicateOrCaseFoldedKeyError(ValueError):
    """Raised when a JSON object contains duplicate or case-colliding keys."""


def strict_json_loads(raw_text: str) -> Any:
    """Parse JSON while rejecting duplicate or case-insensitive colliding keys."""

    def _pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        seen_lower: set[str] = set()
        for k, v in pairs:
            low = k.lower()
            if low in seen_lower:
                raise DuplicateOrCaseFoldedKeyError(f"duplicate or case-colliding JSON key {k!r}")
            seen_lower.add(low)
            out[k] = v
        return out

    return json.loads(raw_text, object_pairs_hook=_pairs_hook)


class UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 connection over a local UNIX domain socket."""

    def __init__(self, unix_socket_path: str, timeout: float = 30.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._unix_socket_path = unix_socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._unix_socket_path)
        self.sock = sock


def normalize_api_path(raw_target: str) -> tuple[str, str, dict[str, list[str]]] | None:
    """Validate and split raw HTTP target into (versioned_path, clean_path, query)."""
    if not raw_target.startswith("/"):
        return None
    path_part, _, query_part = raw_target.partition("?")
    lowered_raw_path = path_part.lower()
    if (
        "//" in path_part
        or ";" in path_part
        or "\\" in path_part
        or "\x00" in raw_target
        or "%00" in lowered_raw_path
        or "%2e" in lowered_raw_path
        or "%5c" in lowered_raw_path
        or "%3b" in lowered_raw_path
    ):
        return None

    unquoted_check = urllib.parse.unquote(path_part)
    if ".." in unquoted_check.split("/"):
        return None

    clean_path = API_PREFIX_RE.sub("", path_part) or "/"
    query = urllib.parse.parse_qs(query_part, keep_blank_values=True)
    return path_part, clean_path, query


def _validate_jovyan_target_path(dst: Any) -> tuple[bool, str]:
    if not isinstance(dst, str) or not dst.startswith("/"):
        return False, f"mount destination {dst!r} must be an absolute path"
    if "\\" in dst or "\x00" in dst or ".." in dst.split("/"):
        return False, f"mount destination {dst!r} contains forbidden traversal segment"
    norm = posixpath.normpath(dst)
    if norm != "/home/jovyan" and not norm.startswith("/home/jovyan/"):
        return False, f"mount destination {dst!r} must stay under /home/jovyan"
    return True, ""


def validate_volume_create_payload(payload: Any) -> tuple[bool, str]:
    if not isinstance(payload, dict):
        return False, "volume create payload must be a JSON object"
    extra_keys = set(payload.keys()) - ALLOWED_VOLUME_CREATE_KEYS
    if extra_keys:
        return False, f"forbidden or mis-cased volume keys: {sorted(extra_keys)}"
    name = payload.get("Name")
    if not isinstance(name, str) or not VOLUME_NAME_RE.match(name):
        return False, f"volume Name {name!r} is outside allowed jupyterhub-* namespace"
    driver = payload.get("Driver") or "local"
    if driver != "local":
        return False, f"volume Driver {driver!r} is forbidden"
    if payload.get("DriverOpts"):
        return False, "volume DriverOpts are forbidden (blocks local bind escapes)"
    return True, ""


def _validate_bind_entry(bind: Any) -> tuple[bool, str]:
    if not isinstance(bind, str):
        return False, "HostConfig.Binds entry must be a string"
    parts = bind.split(":")
    if len(parts) not in (2, 3):
        return False, f"invalid bind specification {bind!r}"
    src, dst = parts[0], parts[1]
    mode = parts[2] if len(parts) == 3 else "rw"
    if src.startswith("/") or src.startswith(".") or "/" in src:
        return False, f"host bind mount source {src!r} is forbidden"
    if not VOLUME_NAME_RE.match(src):
        return False, f"volume {src!r} is outside allowed jupyterhub-* namespace"
    ok, reason = _validate_jovyan_target_path(dst)
    if not ok:
        return False, reason
    if mode not in ("ro", "rw"):
        return False, f"bind mode {mode!r} is forbidden"
    if src == "jupyterhub-examples" and mode != "ro":
        return False, "shared volume jupyterhub-examples must be mounted read-only (ro)"
    return True, ""


def _validate_mount_obj(mount: Any) -> tuple[bool, str]:
    if not isinstance(mount, dict):
        return False, "HostConfig.Mounts entry must be an object"
    extra_keys = set(mount.keys()) - ALLOWED_MOUNT_KEYS
    if extra_keys:
        return False, f"forbidden or mis-cased Mount keys: {sorted(extra_keys)}"
    mtype = mount.get("Type") or "volume"
    if mtype != "volume":
        return False, f"mount Type {mtype!r} is forbidden (only named volumes allowed)"
    src = mount.get("Source") or ""
    dst = mount.get("Target") or ""
    if not isinstance(src, str) or not VOLUME_NAME_RE.match(src):
        return False, f"mount Source {src!r} is outside allowed jupyterhub-* namespace"
    ok, reason = _validate_jovyan_target_path(dst)
    if not ok:
        return False, reason
    if src == "jupyterhub-examples" and mount.get("ReadOnly") is not True:
        return False, "shared volume jupyterhub-examples must set ReadOnly=true"
    vol_opts = mount.get("VolumeOptions")
    if vol_opts is not None:
        if not isinstance(vol_opts, dict) or vol_opts.get("DriverConfig"):
            return False, "Mount VolumeOptions.DriverConfig is forbidden"
    return True, ""


def validate_container_create_payload(
    query: dict[str, list[str]],
    payload: Any,
    *,
    allowed_image: str,
    allowed_network: str,
    max_pids_limit: int = 1024,
) -> tuple[bool, str]:
    names = query.get("name") or []
    if len(names) != 1 or not CONTAINER_NAME_RE.match(names[0]):
        return False, "container create requires ?name=jupyter-<slug>"
    if not isinstance(payload, dict):
        return False, "container create body must be a JSON object"

    extra_top = set(payload.keys()) - ALLOWED_CONTAINER_CREATE_KEYS
    if extra_top:
        return False, f"forbidden or mis-cased container create keys: {sorted(extra_top)}"

    image = payload.get("Image")
    if not isinstance(image, str) or image != allowed_image:
        return False, f"Image {image!r} does not match approved {allowed_image!r}"

    user_val = payload.get("User")
    if user_val is not None and (not isinstance(user_val, str) or user_val not in ALLOWED_USERS):
        return False, f"User {user_val!r} is forbidden (root override blocked)"
    if payload.get("Runtime") not in (None, ""):
        return False, "custom container Runtime is forbidden"
    if payload.get("Healthcheck") is not None:
        return False, "custom container Healthcheck is forbidden"
    if payload.get("MacAddress") is not None:
        return False, "custom container MacAddress is forbidden"

    host_cfg = payload.get("HostConfig")
    if not isinstance(host_cfg, dict):
        return False, "HostConfig object is required"

    extra_hc = set(host_cfg.keys()) - ALLOWED_HOST_CONFIG_KEYS
    if extra_hc:
        return False, f"forbidden or mis-cased HostConfig keys: {sorted(extra_hc)}"

    net_mode = host_cfg.get("NetworkMode")
    if net_mode != allowed_network:
        return False, f"HostConfig.NetworkMode {net_mode!r} must equal {allowed_network!r}"

    if host_cfg.get("Links"):
        return False, "HostConfig.Links must be empty"

    binds = host_cfg.get("Binds")
    if binds is not None:
        if not isinstance(binds, list):
            return False, "HostConfig.Binds must be a list"
        for bind in binds:
            ok, reason = _validate_bind_entry(bind)
            if not ok:
                return False, reason

    mounts = host_cfg.get("Mounts")
    if mounts is not None:
        if not isinstance(mounts, list):
            return False, "HostConfig.Mounts must be a list"
        for mount in mounts:
            ok, reason = _validate_mount_obj(mount)
            if not ok:
                return False, reason

    net_cfg = payload.get("NetworkingConfig")
    if net_cfg is not None:
        if not isinstance(net_cfg, dict) or (set(net_cfg.keys()) - {"EndpointsConfig"}):
            return False, "NetworkingConfig may only contain EndpointsConfig"
        endpoints = net_cfg.get("EndpointsConfig")
        if endpoints is not None:
            if not isinstance(endpoints, dict) or (set(endpoints.keys()) - {allowed_network}):
                return False, f"EndpointsConfig networks outside {allowed_network!r} are forbidden"

    cap_drop_raw = host_cfg.get("CapDrop")
    if not isinstance(cap_drop_raw, list):
        return False, "HostConfig.CapDrop must be a list including 'ALL'"
    cap_drop = {str(c).upper() for c in cap_drop_raw}
    if "ALL" not in cap_drop and "CAP_ALL" not in cap_drop:
        return False, "HostConfig.CapDrop must include 'ALL'"
    if host_cfg.get("CapAdd"):
        return False, "HostConfig.CapAdd must be empty"

    sec_opts_raw = host_cfg.get("SecurityOpt")
    if not isinstance(sec_opts_raw, list) or not sec_opts_raw:
        return False, "HostConfig.SecurityOpt must be a non-empty list"
    sec_opts = {str(s) for s in sec_opts_raw}
    if not (sec_opts <= ALLOWED_SECURITY_OPTS):
        return False, f"HostConfig.SecurityOpt contains forbidden option(s): {sorted(sec_opts - ALLOWED_SECURITY_OPTS)}"
    if not ({"no-new-privileges:true", "no-new-privileges"} & sec_opts):
        return False, "HostConfig.SecurityOpt must include 'no-new-privileges:true'"

    pids_limit = host_cfg.get("PidsLimit")
    if not isinstance(pids_limit, int) or isinstance(pids_limit, bool) or not (1 <= pids_limit <= max_pids_limit):
        return False, f"HostConfig.PidsLimit must be an int in 1..{max_pids_limit}"

    mem = host_cfg.get("Memory")
    mem_swap = host_cfg.get("MemorySwap")
    if not isinstance(mem, int) or isinstance(mem, bool) or not (MIN_MEMORY_BYTES <= mem <= MAX_MEMORY_BYTES):
        return False, f"HostConfig.Memory must be an int in {MIN_MEMORY_BYTES}..{MAX_MEMORY_BYTES}"
    if not isinstance(mem_swap, int) or isinstance(mem_swap, bool) or mem_swap != mem:
        return False, "HostConfig.MemorySwap must equal HostConfig.Memory (0 swap)"

    return True, ""


class DockerSocketProxyServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        unix_socket_path: str,
        *,
        allowed_image: str,
        allowed_network: str,
    ) -> None:
        super().__init__(server_address, DockerSocketProxyHandler)
        self.unix_socket_path = unix_socket_path
        self.allowed_image = allowed_image
        self.allowed_network = allowed_network


class DockerSocketProxyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _send_json(self, status: int, body: Any) -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(raw)
        self.close_connection = True

    def _deny(self, reason: str, status: int = 403) -> None:
        self._send_json(status, {"message": f"docker-socket-proxy denied: {reason}"})

    def _unix_request(
        self,
        method: str,
        target: str,
        body: bytes | None = None,
        content_type: str | None = None,
    ) -> tuple[int, list[tuple[str, str]], bytes]:
        server: DockerSocketProxyServer = self.server  # type: ignore[assignment]
        conn = UnixHTTPConnection(server.unix_socket_path, timeout=30.0)
        try:
            headers = {"Host": "docker", "Connection": "close"}
            if content_type:
                headers["Content-Type"] = content_type
            if body is not None:
                headers["Content-Length"] = str(len(body))
            conn.request(method, target, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, resp.getheaders(), data
        finally:
            conn.close()

    def _forward_raw(
        self,
        method: str,
        target: str,
        body: bytes | None = None,
        content_type: str | None = None,
    ) -> None:
        status, headers, data = self._unix_request(method, target, body=body, content_type=content_type)
        self.send_response(status)
        hop_by_hop = {"transfer-encoding", "connection", "content-length", "keep-alive"}
        for k, v in headers:
            if k.lower() not in hop_by_hop:
                self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        if method != "HEAD":
            self.wfile.write(data)
        self.close_connection = True

    def _read_body(self) -> tuple[bytes | None, str | None]:
        if self.headers.get("Transfer-Encoding") is not None:
            return None, "Transfer-Encoding is not permitted"
        length_hdr = self.headers.get("Content-Length")
        if not length_hdr:
            return b"", None
        try:
            length = int(length_hdr)
        except ValueError:
            return None, "invalid Content-Length"
        if length < 0 or length > MAX_JSON_BODY_BYTES:
            return None, f"request body exceeds {MAX_JSON_BODY_BYTES} bytes"
        return self.rfile.read(length), None

    def _verify_owned_jupyter_container(self, ref: str) -> tuple[bool, int, bytes]:
        status, _, data = self._unix_request("GET", f"/containers/{urllib.parse.quote(ref, safe='')}/json")
        if status == 404:
            return False, 404, data
        if status != 200:
            return False, 403, b""
        try:
            info = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False, 403, b""
        raw_name = str(info.get("Name") or "").lstrip("/")
        if not CONTAINER_NAME_RE.match(raw_name):
            return False, 403, b""
        return True, 200, data

    def _dispatch(self) -> None:
        server: DockerSocketProxyServer = self.server  # type: ignore[assignment]
        raw_line = getattr(self, "raw_requestline", b"").decode("latin-1", errors="replace")
        raw_parts = raw_line.split()
        wire_target = raw_parts[1] if len(raw_parts) >= 2 else self.path
        if normalize_api_path(wire_target) is None:
            self._deny("malformed or ambiguous URI")
            return
        parsed = normalize_api_path(self.path)
        if parsed is None:
            self._deny("malformed or ambiguous URI")
            return
        _, clean_path, query = parsed
        method = self.command

        # 1. Read-only daemon handshake endpoints
        if method in ("GET", "HEAD") and clean_path in ("/_ping", "/version", "/info"):
            self._forward_raw(method, self.path)
            return

        # 2. Image inspection (allowed singleuser image only)
        img_match = IMAGE_JSON_RE.match(clean_path)
        if method == "GET" and img_match:
            img_ref = urllib.parse.unquote(img_match.group(1))
            if img_ref != server.allowed_image and not img_ref.startswith("sha256:"):
                self._deny(f"image {img_ref!r} inspection is not permitted")
                return
            self._forward_raw("GET", self.path)
            return

        # 3. Network inspection & filtered listing (dp-analyst only)
        net_match = NETWORK_GET_RE.match(clean_path)
        if method == "GET" and net_match:
            net_ref = net_match.group(1)
            if net_ref is not None:
                if net_ref != server.allowed_network:
                    self._deny(f"network {net_ref!r} inspection is not permitted")
                    return
                self._forward_raw("GET", self.path)
                return
            status, _, data = self._unix_request("GET", self.path)
            if status != 200:
                self._send_json(status, {"message": "upstream network list error"})
                return
            nets = json.loads(data.decode("utf-8"))
            filtered_nets = [
                n for n in (nets if isinstance(nets, list) else [])
                if isinstance(n, dict) and n.get("Name") == server.allowed_network
            ]
            self._send_json(200, filtered_nets)
            return

        # 4. Volume inspection, filtered listing & creation (jupyterhub-* only)
        vol_match = VOLUME_GET_RE.match(clean_path)
        if method == "GET" and vol_match:
            vol_ref = vol_match.group(1)
            if vol_ref is not None:
                if not VOLUME_NAME_RE.match(vol_ref):
                    self._deny(f"volume {vol_ref!r} inspection is not permitted")
                    return
                self._forward_raw("GET", self.path)
                return
            status, _, data = self._unix_request("GET", self.path)
            if status != 200:
                self._send_json(status, {"message": "upstream volume list error"})
                return
            vol_doc = json.loads(data.decode("utf-8"))
            vols = vol_doc.get("Volumes") if isinstance(vol_doc, dict) else []
            filtered_vols = [
                v for v in (vols or [])
                if isinstance(v, dict) and VOLUME_NAME_RE.match(str(v.get("Name") or ""))
            ]
            self._send_json(200, {"Volumes": filtered_vols, "Warnings": []})
            return

        if method == "POST" and clean_path == "/volumes/create":
            raw_body, err = self._read_body()
            if err or raw_body is None:
                self._deny(err or "invalid body", status=400)
                return
            try:
                payload = strict_json_loads(raw_body.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError, DuplicateOrCaseFoldedKeyError) as exc:
                self._deny(f"invalid JSON body: {exc}", status=400)
                return
            ok, reason = validate_volume_create_payload(payload)
            if not ok:
                self._deny(reason)
                return
            canonical_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._forward_raw("POST", self.path, body=canonical_body, content_type="application/json")
            return

        # 5. Container list (filtered strictly to jupyter-* containers)
        if method == "GET" and clean_path == "/containers/json":
            status, _, data = self._unix_request("GET", self.path)
            if status != 200:
                self._send_json(status, {"message": "upstream container list error"})
                return
            items = json.loads(data.decode("utf-8"))
            filtered = [
                item
                for item in items
                if isinstance(item, dict)
                and any(
                    CONTAINER_NAME_RE.match(str(n).lstrip("/"))
                    for n in (item.get("Names") or [])
                )
            ]
            self._send_json(200, filtered)
            return

        # 6. Container create (full L7 JSON HostConfig & Mounts validation + canonical re-serialization)
        if method == "POST" and clean_path == "/containers/create":
            raw_body, err = self._read_body()
            if err or raw_body is None:
                self._deny(err or "invalid body", status=400)
                return
            try:
                payload = strict_json_loads(raw_body.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError, DuplicateOrCaseFoldedKeyError) as exc:
                self._deny(f"invalid JSON body: {exc}", status=400)
                return
            ok, reason = validate_container_create_payload(
                query,
                payload,
                allowed_image=server.allowed_image,
                allowed_network=server.allowed_network,
            )
            if not ok:
                self._deny(reason)
                return
            canonical_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._forward_raw("POST", self.path, body=canonical_body, content_type="application/json")
            return

        # 7. Per-container lifecycle operations (jupyter-* ownership verified first!)
        act_match = CONTAINER_ACTION_RE.match(clean_path)
        if act_match:
            ref, action = act_match.group(1), act_match.group(2)
            if method == "GET" and action in ("json", "logs"):
                allowed, up_status, inspect_bytes = self._verify_owned_jupyter_container(ref)
                if not allowed:
                    if up_status == 404:
                        self._send_json(404, {"message": f"No such container: {ref}"})
                    else:
                        self._deny(f"container {ref!r} is outside jupyter-* scope")
                    return
                if action == "json":
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(inspect_bytes)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(inspect_bytes)
                    self.close_connection = True
                    return
                self._forward_raw("GET", self.path)
                return

            if method == "POST" and action in ("start", "stop", "kill", "wait"):
                allowed, up_status, _ = self._verify_owned_jupyter_container(ref)
                if not allowed:
                    if up_status == 404:
                        self._send_json(404, {"message": f"No such container: {ref}"})
                    else:
                        self._deny(f"container {ref!r} is outside jupyter-* scope")
                    return
                raw_body, err = self._read_body()
                if err:
                    self._deny(err, status=400)
                    return
                self._forward_raw(
                    "POST",
                    self.path,
                    body=raw_body or None,
                    content_type=self.headers.get("Content-Type"),
                )
                return

            if method == "DELETE" and action is None:
                allowed, up_status, _ = self._verify_owned_jupyter_container(ref)
                if not allowed:
                    if up_status == 404:
                        self._send_json(404, {"message": f"No such container: {ref}"})
                    else:
                        self._deny(f"container {ref!r} is outside jupyter-* scope")
                    return
                self._forward_raw("DELETE", self.path)
                return

        self._deny(f"{method} {clean_path} is not permitted")

    def do_HEAD(self) -> None:  # noqa: N802
        self._dispatch()

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch()

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch()

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch()

    def do_PUT(self) -> None:  # noqa: N802
        self._deny("PUT is not permitted")


def main() -> int:
    parser = argparse.ArgumentParser(description="L7 Docker socket proxy for JupyterHub")
    parser.add_argument(
        "--listen",
        default=os.environ.get("DOCKER_PROXY_LISTEN", "0.0.0.0:2375"),
        help="TCP bind host:port inside the internal dp-jupyter-docker network",
    )
    parser.add_argument(
        "--unix-socket",
        default=os.environ.get("DOCKER_UNIX_SOCKET", "/var/run/docker.sock"),
        help="Path to the host Docker UNIX socket (mounted read-only)",
    )
    parser.add_argument(
        "--allowed-image",
        default=os.environ.get("ALLOWED_SINGLEUSER_IMAGE", "data-platform/jupyter-singleuser:latest"),
        help="Exact singleuser image allowed for POST /containers/create",
    )
    parser.add_argument(
        "--allowed-network",
        default=os.environ.get("ALLOWED_SINGLEUSER_NETWORK", "dp-analyst"),
        help="Exact Docker network allowed for spawned singleuser containers",
    )
    args = parser.parse_args()
    host, _, port_str = args.listen.rpartition(":")
    server = DockerSocketProxyServer(
        (host or "0.0.0.0", int(port_str)),
        args.unix_socket,
        allowed_image=args.allowed_image,
        allowed_network=args.allowed_network,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
