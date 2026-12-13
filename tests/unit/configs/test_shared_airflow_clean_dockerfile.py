"""Unit contracts for ceremony-free shared Airflow Dockerfile (`Dockerfile.shared-clean`, Refs #1489)."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
LEGACY_DOCKERFILE = ROOT / "docker" / "images" / "airflow" / "Dockerfile"
CLEAN_DOCKERFILE = ROOT / "docker" / "images" / "airflow" / "Dockerfile.shared-clean"

_SHA256_RE = re.compile(r"\b[0-9a-f]{64}\b")


def _non_comment_lines(text: str) -> list[str]:
    return [
        line
        for line in text.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]


def test_clean_shared_dockerfile_defines_base_and_scheduler_targets() -> None:
    text = CLEAN_DOCKERFILE.read_text(encoding="utf-8")
    assert "FROM apache/airflow:2.11.2-python3.11@sha256:" in text
    assert " AS airflow-base-clean" in text
    assert "FROM airflow-base-clean AS airflow-scheduler-clean" in text
    assert 'ENTRYPOINT ["/usr/bin/dumb-init", "--", "/entrypoint"]' in text
    assert 'PYTHONPATH="/opt/airflow:/opt/airflow/dags"' in text


def test_clean_shared_dockerfile_preserves_every_pinned_sha256_from_legacy_dockerfile() -> None:
    legacy_digests = set(_SHA256_RE.findall(LEGACY_DOCKERFILE.read_text(encoding="utf-8")))
    clean_digests = set(_SHA256_RE.findall(CLEAN_DOCKERFILE.read_text(encoding="utf-8")))
    assert legacy_digests, "expected pinned SHA-256 digests in legacy Dockerfile"
    assert clean_digests == legacy_digests


def test_clean_shared_dockerfile_excludes_retired_ws954_ceremony_and_poison_pills() -> None:
    active_code = "\n".join(_non_comment_lines(CLEAN_DOCKERFILE.read_text(encoding="utf-8")))
    forbidden_tokens = (
        "whoscored_runtime_startup.py",
        "whoscored_runtime_pth.py",
        "whoscored-runtime-trust-root",
        "/usr/local/share/whoscored/airflow.cfg",
        "AIRFLOW_CONFIG=/usr/local/share/whoscored",
        "__whoscored_runtime_bytecode_disabled__",
        "_exit(78)",
        "whoscored_production_gate.py",
        "whoscored-production-entrypoint",
        "whoscored-production-python",
        "build-provenance-attestation.json",
        "build-provenance-manifest.json",
        "whoscored_capacity_worker_bootstrap.py",
        "airflow-whoscored-proxy",
    )
    for token in forbidden_tokens:
        assert token not in active_code, f"retired ws954 token leaked into Dockerfile.shared-clean: {token}"
