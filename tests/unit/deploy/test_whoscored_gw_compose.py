"""Regression checks for the live WhoScored FlareSolverr gateway compose."""

from __future__ import annotations

import re
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[3]
GW_COMPOSE_PATH = ROOT / "deploy" / "whoscored" / "gw.compose.yaml"
SHARED_COMPOSE_PATH = ROOT / "compose.yaml"


def test_whoscored_gw_compose_pins_digest_hardening_and_adtech_parity():
    gw_doc = yaml.safe_load(GW_COMPOSE_PATH.read_text(encoding="utf-8"))
    shared_doc = yaml.safe_load(SHARED_COMPOSE_PATH.read_text(encoding="utf-8"))

    assert gw_doc.get("name") == "whoscored-gw"
    services = gw_doc.get("services") or {}
    assert set(services) == {"whoscored_flaresolverr"}

    ws_service = services["whoscored_flaresolverr"]
    image = str(ws_service.get("image") or "")
    assert re.search(r"@sha256:[0-9a-f]{64}\Z", image), image
    assert ws_service.get("read_only") is True
    assert "no-new-privileges:true" in (ws_service.get("security_opt") or [])
    assert ws_service.get("cap_drop") == ["ALL"]
    assert ws_service.get("healthcheck")

    resources = (ws_service.get("deploy") or {}).get("resources") or {}
    assert (resources.get("limits") or {}).get("memory")
    assert (resources.get("reservations") or {}).get("memory")

    ws_env = ws_service.get("environment") or {}
    shared_fs_env = (
        (shared_doc.get("services") or {})
        .get("flaresolverr", {})
        .get("environment", {})
    )
    assert ws_env.get("FLARESOLVERR_BLOCK_ADTECH") == "true"
    assert shared_fs_env.get("FLARESOLVERR_BLOCK_ADTECH") == "true"
