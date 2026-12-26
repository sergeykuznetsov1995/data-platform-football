"""End-to-end offline golden-fixture test for DuckDB prototype and Iceberg/DuckDB spike."""

from __future__ import annotations

from pathlib import Path

from identity.prototype import run_prototype
from identity.spike import run_iceberg_duckdb_spike

FIXTURE_SLICE = Path(__file__).resolve().parents[2] / "fixtures" / "identity" / "silver_slice_sample"


def test_prototype_offline_on_real_silver_sample(tmp_path: Path):
    res_off = run_prototype(
        FIXTURE_SLICE,
        db_path=tmp_path / "proto_off.duckdb",
        use_reep_evidence=False,
        spill_dir=tmp_path / "spill",
        run_id="ci_proto_off",
    )
    assert res_off["inputs"]["matches"] > 0
    assert res_off["inputs"]["clubelo_provisional_quarantined"] > 0
    assert res_off["match_links_count"] > 0
    assert res_off["cannot_link_violations"] == 0
    assert res_off["replay_check"]["zero_diff"] is True
    assert res_off["replay_check"]["second_run_changes"] == 0

    # With Reep ablation enabled (synthetic bridge matching first linked pair)
    first_ml = res_off["match_links"][0]
    fake_bridges = {
        (first_ml["left"]["source_system"], str(first_ml["left"]["match_id"])): "reep_test_1",
        (first_ml["right"]["source_system"], str(first_ml["right"]["match_id"])): "reep_test_1",
    }
    res_on = run_prototype(
        FIXTURE_SLICE,
        db_path=tmp_path / "proto_on.duckdb",
        use_reep_evidence=True,
        reep_bridges=fake_bridges,
        spill_dir=tmp_path / "spill",
        run_id="ci_proto_on",
    )
    assert res_on["match_links_count"] >= res_off["match_links_count"]
    assert res_on["cannot_link_violations"] == 0
    assert res_on["replay_check"]["zero_diff"] is True


def test_iceberg_duckdb_spike_offline(tmp_path: Path):
    res = run_iceberg_duckdb_spike(work_dir=tmp_path / "spike", row_count=100)
    assert res["row_count"] == 100
    assert res["path_b_pyiceberg_to_arrow_to_duckdb"]["status"] == "OK"
    assert res["recommendation"] == "pyiceberg_scan_to_arrow_to_duckdb"


def test_reep_bridge_cannot_override_hard_veto(tmp_path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    slice_dir = tmp_path / "veto_slice"
    slice_dir.mkdir()
    matches = [
        {
            "source_system": "fotmob",
            "match_id": "1",
            "competition_name": "WSL",
            "season_slug": "2526",
            "match_date": "2025-10-01",
            "home_team_name": "Arsenal",
            "away_team_name": "Chelsea",
            "home_score": 2,
            "away_score": 1,
            "gender": "female",
            "age_group": "senior",
            "tier": 1,
            "competition_type": "league",
            "is_neutral_venue": False,
            "match_status": "completed",
        },
        {
            "source_system": "sofascore",
            "match_id": "2",
            "competition_name": "Premier League",
            "season_slug": "2526",
            "match_date": "2025-10-01",
            "home_team_name": "Arsenal",
            "away_team_name": "Chelsea",
            "home_score": 2,
            "away_score": 1,
            "gender": "male",
            "age_group": "senior",
            "tier": 1,
            "competition_type": "league",
            "is_neutral_venue": False,
            "match_status": "completed",
        },
    ]
    pq.write_table(pa.Table.from_pylist(matches), slice_dir / "matches.parquet")
    res = run_prototype(
        slice_dir,
        db_path=tmp_path / "veto.duckdb",
        use_reep_evidence=True,
        reep_bridges={("fotmob", "1"): "reep_bad", ("sofascore", "2"): "reep_bad"},
        run_id="veto_test",
    )
    assert res["match_links_count"] == 0
    assert res["match_review_count"] == 0
