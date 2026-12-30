"""Behavioral unit tests for scripts/fotmob_runtime.py manifest admission."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts import fotmob_runtime
from tests.unit.scripts.fotmob_runtime_fixture import (
    isolated_runtime_proof,
    materialize_shared_runtime,
)


def test_runtime_manifests_require_heatmap_collector_and_fail_closed_when_missing(
    tmp_path: Path,
) -> None:
    shared = materialize_shared_runtime(tmp_path)
    isolated = isolated_runtime_proof(tmp_path)

    assert "scrapers/fotmob/heatmap_collector.py" in shared
    assert "scrapers/fotmob/heatmap_collector.py" in isolated

    (tmp_path / "scrapers/fotmob/heatmap_collector.py").unlink()
    with pytest.raises(
        fotmob_runtime.RuntimeBindingError,
        match="scrapers/fotmob/heatmap_collector.py",
    ):
        fotmob_runtime.shared_runtime_manifest(tmp_path)


def test_runtime_inventory_tracks_only_the_two_active_contour_dags() -> None:
    expected = {"dag_orchestrate_fotmob", "dag_ingest_fotmob"}
    assert fotmob_runtime.EXPECTED_DAGS == expected
    assert fotmob_runtime.AUTOMATIC_ACTIVE_DAGS == expected
    assert fotmob_runtime.AUTOMATIC_DAGBAG_DAGS == expected
    assert fotmob_runtime.LEGACY_OWNER_DAGS == frozenset()
    assert fotmob_runtime.AUTOMATIC_EXPECTED_SCHEDULES == {
        "dag_orchestrate_fotmob": "*/5 * * * *",
        "dag_ingest_fotmob": "None",
    }
    assert fotmob_runtime.ISOLATED_DAG_ROOT_PATHS == {
        "dags/dag_orchestrate_fotmob.py",
        "dags/dag_ingest_fotmob.py",
    }
