"""Unit tests for public ingress Caddyfile, Fail2ban jails/filters, and host firewall guard."""

from __future__ import annotations

import configparser
import os
import re
import shutil
import subprocess
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
CADDYFILE = ROOT / "configs" / "caddy" / "Caddyfile"
CADDYFILE_HYBRID = ROOT / "configs" / "caddy" / "Caddyfile.hybrid.example"
JAIL_LOCAL = ROOT / "configs" / "fail2ban" / "jail.d" / "caddy.local"
FILTER_4XX = ROOT / "configs" / "fail2ban" / "filter.d" / "caddy-4xx.conf"
FILTER_KC_LOGIN = ROOT / "configs" / "fail2ban" / "filter.d" / "caddy-kc-login.conf"
FIREWALL_SCRIPT = ROOT / "deploy" / "watchdog" / "apply_host_firewall.sh"

pytestmark = pytest.mark.unit


def _extract_caddy_block(text: str, header_prefix: str) -> str:
    """Extract top-level Caddy block body starting with ``header_prefix {``."""
    pattern = re.compile(
        r"^" + re.escape(header_prefix) + r"\s*\{(.*?)^\}",
        re.M | re.S,
    )
    match = pattern.search(text)
    assert match is not None, f"Missing top-level Caddy block: {header_prefix}"
    return match.group(1)


class TestCaddyfileHardening:
    def test_disables_advertised_http3_while_udp_443_unpublished(self) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        assert "protocols h1 h2" in text

    def test_all_public_vhosts_enable_security_headers_and_logging(self) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        sec_snippet = _extract_caddy_block(text, "(security_headers)")
        for header_name in (
            "Strict-Transport-Security",
            "X-Content-Type-Options",
            "X-Frame-Options",
            "Referrer-Policy",
            "Permissions-Policy",
            "-Server",
        ):
            assert header_name in sec_snippet

        for sub in ("bi", "auth", "jupyter", "airflow", "trino", "meta"):
            body = _extract_caddy_block(text, f"https://{sub}.{{$PLATFORM_DOMAIN}}")
            assert "import logging" in body, sub
            assert "import security_headers" in body, sub
            assert "import upstream_down" in body, sub

        landing = _extract_caddy_block(text, "https://football.{$PLATFORM_DOMAIN}")
        assert "import logging" in landing
        assert "Strict-Transport-Security" in landing
        assert "X-Frame-Options" in landing
        assert "X-Content-Type-Options" in landing

    def test_keycloak_uses_positive_allowlist_and_blocks_matrix_and_double_slash_bypasses(
        self,
    ) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        auth_body = _extract_caddy_block(text, "https://auth.{$PLATFORM_DOMAIN}")

        # Must NOT rely on the old blacklist `@admin path /admin ...`
        assert "@admin " not in auth_body
        # Must block //, ; (JAX-RS matrix params), .., and percent-encoded %2f/%3b/%5c/%2e
        # strictly on {http.request.orig_uri.path} (NOT full orig_uri, which contains
        # ?redirect_uri=https%3A%2F%2F... during OIDC login/logout!).
        assert "path_regexp (?i)(//|;|\\.\\.)" in auth_body
        assert "{http.request.orig_uri.path}.matches" in auth_body
        assert "{http.request.orig_uri}.matches" not in auth_body
        assert "%2f|%5c|%3b|%2e|%00" in auth_body
        # Positive allowlist for realm football + static theme assets, default deny 403
        assert (
            "@allowed_kc path /realms/football /realms/football/* /resources/* /js/* /robots.txt"
            in auth_body
        )
        assert "handle @allowed_kc" in auth_body
        assert re.search(r"handle\s*\{\s*respond 403\s*\}", auth_body)

    def test_airflow_blocks_external_authorization_header_and_health(self) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        airflow_body = _extract_caddy_block(text, "https://airflow.{$PLATFORM_DOMAIN}")
        assert "@external_auth_header header Authorization *" in airflow_body
        assert "respond @external_auth_header 403" in airflow_body
        assert "header_up -Authorization" in airflow_body
        assert "/health" in airflow_body and "/api/v1/health" in airflow_body
        assert "respond @blocked_airflow 403" in airflow_body

    def test_superset_preserves_keepalive_off_hotfix_and_body_cap(self) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        bi_body = _extract_caddy_block(text, "https://bi.{$PLATFORM_DOMAIN}")
        assert "keepalive off" in bi_body
        assert "max_size 2MB" in bi_body
        assert "@blocked_bi path /health" in bi_body

    def test_diagnostic_endpoints_blocked_on_trino_jupyter_and_openmetadata(self) -> None:
        text = CADDYFILE.read_text(encoding="utf-8")
        trino_body = _extract_caddy_block(text, "https://trino.{$PLATFORM_DOMAIN}")
        jupyter_body = _extract_caddy_block(text, "https://jupyter.{$PLATFORM_DOMAIN}")
        meta_body = _extract_caddy_block(text, "https://meta.{$PLATFORM_DOMAIN}")

        assert "/v1/info" in trino_body and "respond @blocked_trino 403" in trino_body
        assert "/hub/health" in jupyter_body and "/hub/api" in jupyter_body
        assert "respond @blocked_jupyter 403" in jupyter_body
        assert "/api/v1/system/config/jwks" in meta_body
        assert "/swagger.html" in meta_body and "/swagger" in meta_body
        assert "{http.request.orig_uri.path}.matches" in meta_body
        # OpenMetadata SPA needs /api/v1/system/config/auth on boot — must remain open
        assert "/api/v1/system/config/auth" not in meta_body

    def test_hybrid_example_protects_master_realm_outside_vpn(self) -> None:
        text = CADDYFILE_HYBRID.read_text(encoding="utf-8")
        auth_body = _extract_caddy_block(text, "https://auth.{$PLATFORM_DOMAIN}")
        assert "/realms/football" in auth_body
        assert "path_regexp (?i)(//|;|\\.\\.)" in auth_body
        assert "{http.request.orig_uri.path}.matches" in auth_body
        assert "{http.request.orig_uri}.matches" not in auth_body
        # VPN handle must precede encoded/ambiguous path blocks so Admin REST API works on VPN
        assert auth_body.index("handle @vpn") < auth_body.index("handle @encoded_kc")
        assert re.search(r"handle\s*\{\s*respond 403\s*\}", auth_body)


class TestFail2banConfig:
    def test_jails_override_systemd_backend_and_scope_banaction_to_caddy(self) -> None:
        parser = configparser.ConfigParser()
        parser.read(JAIL_LOCAL, encoding="utf-8")

        # DEFAULT must NOT override banaction globally (would clobber [sshd] INPUT jail).
        assert "banaction" not in parser.defaults()
        assert "172.16.0.0/12" in parser.defaults()["ignoreip"]
        assert "192.168.0.0/16" in parser.defaults()["ignoreip"]

        for section in ("caddy-4xx", "caddy-kc-login"):
            assert parser.has_section(section)
            assert parser.get(section, "enabled") == "true"
            assert parser.get(section, "backend") == "auto"
            assert (
                parser.get(section, "banaction")
                == 'iptables-allports[chain="DOCKER-USER"]'
            )
            assert parser.get(section, "logpath") == "/var/log/caddy/access.log"

    def test_filter_regexes_match_caddy_json_lines_and_ignore_benign_traffic(
        self,
    ) -> None:
        kc_cfg = configparser.ConfigParser(interpolation=None)
        kc_cfg.read(FILTER_KC_LOGIN, encoding="utf-8")
        kc_pattern = kc_cfg.get("Definition", "failregex").replace(
            "<HOST>", r"(?P<host>[0-9.]+)"
        )
        kc_re = re.compile(kc_pattern)

        c4_cfg = configparser.ConfigParser(interpolation=None)
        c4_cfg.read(FILTER_4XX, encoding="utf-8")
        c4_pattern = c4_cfg.get("Definition", "failregex").replace(
            "<HOST>", r"(?P<host>[0-9.]+)"
        )
        c4_re = re.compile(c4_pattern)

        def _line(method: str, uri: str, status: int, ip: str = "203.0.113.9") -> str:
            return (
                f'{{"level":"info","ts":"2026-12-13T04:10:00Z","request":'
                f'{{"remote_ip":"{ip}","client_ip":"{ip}","method":"{method}",'
                f'"host":"auth.example.test","uri":"{uri}"}},"status":{status}}}'
            )

        for attack_uri in (
            "/realms/football/login-actions/authenticate?session_code=abc",
            "/realms/football/protocol/openid-connect/token",
            "/login",
            "/login/",
            "/login?next=%2F",
            "/hub/login",
            "/hub/login?next=%2Fhub%2F",
            "/api/v1/users/login",
        ):
            m = kc_re.search(_line("POST", attack_uri, 200))
            assert m is not None, f"Expected match for POST {attack_uri}"
            assert m.group("host") == "203.0.113.9"

        # GET on login page, prefix-lookalike paths, or POST to chart data must NOT match
        assert kc_re.search(_line("GET", "/login/", 200)) is None
        assert kc_re.search(_line("POST", "/login-other", 200)) is None
        assert kc_re.search(_line("POST", "/api/v1/chart/data", 200)) is None

        # 401 and 403 match caddy-4xx; 200 and 404 do not
        assert c4_re.search(_line("GET", "/api/v1/dags", 401)) is not None
        assert c4_re.search(_line("GET", "/admin/master/console/", 403)) is not None
        assert c4_re.search(_line("GET", "/missing", 404)) is None
        assert c4_re.search(_line("GET", "/", 200)) is None

        if shutil.which("fail2ban-regex"):
            sample = _line("POST", "/realms/football/protocol/openid-connect/token", 200)
            proc = subprocess.run(
                ["fail2ban-regex", sample, str(FILTER_KC_LOGIN)],
                check=True,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert "1 matched, 0 missed" in proc.stdout


class TestHostFirewallGuardScript:
    def test_bash_syntax_and_systemd_unit_output(self) -> None:
        subprocess.run(["bash", "-n", str(FIREWALL_SCRIPT)], check=True, timeout=10)
        proc = subprocess.run(
            ["bash", str(FIREWALL_SCRIPT), "--print-systemd-unit"],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert "After=network-online.target docker.service" in proc.stdout
        assert "PartOf=docker.service" in proc.stdout
        assert "RemainAfterExit" not in proc.stdout
        assert "--apply" in proc.stdout

        tproc = subprocess.run(
            ["bash", str(FIREWALL_SCRIPT), "--print-systemd-timer"],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert "OnUnitActiveSec=60s" in tproc.stdout
        assert "Unit=dpf-host-firewall.service" in tproc.stdout

    def test_apply_prunes_stale_trino_ip_and_Preserves_fail2ban_rules(
        self, tmp_path: Path
    ) -> None:
        state_v4 = tmp_path / "iptables.state"
        state_v6 = tmp_path / "ip6tables.state"
        # Seed with a stale trino IP (172.22.0.99) and an unmanaged Fail2ban rule (f2b-caddy-4xx).
        state_v4.write_text(
            textwrap.dedent(
                """\
                -P INPUT ACCEPT
                -A INPUT -s 172.22.0.99/32 -d 172.22.0.1/32 -i br-00e1255d3457 -p tcp -m tcp --dport 18084 -m comment --comment dpf-fw-managed -j ACCEPT
                -A INPUT -p tcp -j f2b-sshd
                -N DOCKER-USER
                -A DOCKER-USER -j f2b-caddy-4xx
                -A DOCKER-USER -j RETURN
                -A DOCKER-USER -s 172.22.0.6/32 -d 172.22.0.3/32 -i br-00e1255d3457 -o br-00e1255d3457 -p tcp -m tcp --dport 5432 -m conntrack --ctstate NEW -m comment --comment dpf-fw-managed -j DROP
                """
            ),
            encoding="utf-8",
        )
        state_v6.write_text("-P INPUT ACCEPT\n", encoding="utf-8")

        fake_bin = tmp_path / "bin"
        fake_bin.mkdir()

        fake_docker = fake_bin / "docker"
        fake_docker.write_text(
            textwrap.dedent(
                """\
                #!/usr/bin/env bash
                set -euo pipefail
                if [[ "$1" == "network" && "$2" == "inspect" ]]; then
                  if [[ "$*" == *"{{.Id}}"* ]]; then
                    echo "00e1255d3457abcdef012345"
                  else
                    echo "172.22.0.1"
                  fi
                  exit 0
                fi
                if [[ "$1" == "inspect" ]]; then
                  name="${!#}"
                  case "$name" in
                    trino) echo "172.22.0.16" ;;
                    flaresolverr) echo "172.22.0.6" ;;
                    postgres) echo "172.22.0.3" ;;
                    keycloak) echo "172.22.0.25" ;;
                    opensearch) echo "172.22.0.26" ;;
                    *) echo "" ;;
                  esac
                  exit 0
                fi
                exit 1
                """
            ),
            encoding="utf-8",
        )
        fake_docker.chmod(0o755)

        fake_ipt = fake_bin / "fake-ipt.py"
        fake_ipt.write_text(
            textwrap.dedent(
                """\
                #!/usr/bin/env python3
                import pathlib, sys
                state_path = pathlib.Path(sys.argv[1])
                args = sys.argv[2:]
                lines = [l for l in state_path.read_text().splitlines() if l.strip()]

                def chain_exists(ch):
                    return ch == "INPUT" or any(l == f"-N {ch}" for l in lines)

                op = args[0]
                if op == "-S":
                    ch = args[1]
                    if not chain_exists(ch):
                        sys.exit(1)
                    for l in lines:
                        if l in (f"-P {ch} ACCEPT", f"-N {ch}") or l.startswith(f"-A {ch} "):
                            print(l)
                    sys.exit(0)
                if op == "-N":
                    ch = args[1]
                    if not chain_exists(ch):
                        lines.append(f"-N {ch}")
                        state_path.write_text("\\n".join(lines) + "\\n")
                    sys.exit(0)
                if op == "-C":
                    target = "-A " + " ".join(args[1:])
                    sys.exit(0 if target in lines else 1)
                if op == "-D":
                    target = "-A " + " ".join(args[1:])
                    if target not in lines:
                        sys.exit(1)
                    lines.remove(target)
                    state_path.write_text("\\n".join(lines) + "\\n")
                    sys.exit(0)
                if op == "-I":
                    ch = args[1]
                    pos = int(args[2])
                    spec = f"-A {ch} " + " ".join(args[3:])
                    chain_idxs = [i for i, l in enumerate(lines) if l.startswith(f"-A {ch} ")]
                    if not chain_idxs or pos > len(chain_idxs):
                        lines.append(spec)
                    else:
                        lines.insert(chain_idxs[pos - 1], spec)
                    state_path.write_text("\\n".join(lines) + "\\n")
                    sys.exit(0)
                sys.exit(2)
                """
            ),
            encoding="utf-8",
        )
        fake_ipt.chmod(0o755)

        for name, st in (("iptables", state_v4), ("ip6tables", state_v6)):
            wrapper = fake_bin / name
            wrapper.write_text(
                f'#!/usr/bin/env bash\nexec "{fake_ipt}" "{st}" "$@"\n',
                encoding="utf-8",
            )
            wrapper.chmod(0o755)

        env = {
            **os.environ,
            "PATH": f"{fake_bin}:{os.environ['PATH']}",
            "DPF_FW_DOCKER_BIN": str(fake_docker),
            "DPF_FW_IPTABLES_BIN": str(fake_bin / "iptables"),
            "DPF_FW_IP6TABLES_BIN": str(fake_bin / "ip6tables"),
            "DPF_FW_LOCK_FILE": str(tmp_path / "fw.lock"),
        }

        # 1. --check must fail before --apply due to stale 172.22.0.99 and missing rules.
        chk1 = subprocess.run(
            ["bash", str(FIREWALL_SCRIPT), "--check"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert chk1.returncode == 1
        assert "STALE_RULE" in chk1.stdout

        # 2. --apply reconciles rules cleanly.
        subprocess.run(
            ["bash", str(FIREWALL_SCRIPT), "--apply"],
            env=env,
            check=True,
            timeout=15,
        )

        # 3. --check now passes idempotently.
        chk2 = subprocess.run(
            ["bash", str(FIREWALL_SCRIPT), "--check"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert chk2.returncode == 0, chk2.stdout + chk2.stderr

        final_v4 = state_v4.read_text(encoding="utf-8")
        assert "172.22.0.99" not in final_v4, "stale trino IP must be pruned"
        assert "172.22.0.16/32" in final_v4, "live trino IP must be allowed to :18084"
        assert "-A INPUT -p tcp -j f2b-sshd" in final_v4, "f2b-sshd preserved"
        assert "-A DOCKER-USER -j f2b-caddy-4xx" in final_v4, "f2b-caddy-4xx preserved"
        # INPUT ACCEPT for trino must appear BEFORE INPUT DROP on :18084
        assert final_v4.index("172.22.0.16/32") < final_v4.index(
            "--dport 18084 -m conntrack --ctstate NEW -m comment --comment dpf-fw-managed -j DROP"
        )
        # flaresolverr isolated from keycloak and opensearch too, BEFORE -j RETURN
        assert "172.22.0.25/32" in final_v4 and "8080,9000" in final_v4
        assert "172.22.0.26/32" in final_v4 and "--dport 9200" in final_v4
        assert final_v4.index("172.22.0.3/32") < final_v4.index("-A DOCKER-USER -j RETURN")
        assert "-N DOCKER-USER" in state_v6.read_text(encoding="utf-8")
