"""Parity check between WhoScored FlareSolverr Dockerfile copies."""

from __future__ import annotations

from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_whoscored_flaresolverr_runtime_copies_are_byte_identical():
    pairs = (
        (
            ROOT / "docker/images/airflow/whoscored-flaresolverr-runtime.Dockerfile",
            ROOT / "docker/images/flaresolverr-whoscored/Dockerfile",
        ),
        (
            ROOT / "docker/images/airflow/whoscored-flaresolverr-runtime.Dockerfile.dockerignore",
            ROOT / "docker/images/flaresolverr-whoscored/Dockerfile.dockerignore",
        ),
        (
            ROOT / "docker/images/airflow/whoscored-flaresolverr-runtime.entrypoint.sh",
            ROOT / "docker/images/flaresolverr-whoscored/entrypoint.sh",
        ),
    )
    for airflow_copy, image_copy in pairs:
        assert airflow_copy.is_file(), f"missing {airflow_copy}"
        assert image_copy.is_file(), f"missing {image_copy}"
        assert airflow_copy.read_bytes() == image_copy.read_bytes(), (
            f"{airflow_copy} drifted from {image_copy}"
        )
