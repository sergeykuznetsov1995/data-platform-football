"""Unit tests for Wave 2 smart-wide expansion and Wave 1 review follow-ups (#3004, Refs #2883)."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import pytest

from identity import daily_extract, daily_runner, lifecycle, pipeline, review_cli, writer
from identity.backbone import run_backbone_resolution
from identity.backbone_models import (
    KNOWN_COMPETITION_MAP,
    CompetitionInput,
    MatchInput,
    SeasonInput,
    TeamInput,
    derive_team_profile,
    infer_competition_context,
    normalize_country_code,
    normalize_espn_scores,
    normalize_season_phase,
)
from identity.contracts import load_competition_tiers
from identity.daily_extract import (
    ESPN_COMP_SLUGS,
    FBREF_COMP_IDS,
    FOTMOB_COMP_IDS,
    SOFASCORE_COMP_IDS,
    TM_COMP_IDS,
    WHOSCORED_COMP_IDS,
    _infer_espn_season_format_hint,
)
from identity.store import IdentityStore, compute_full_store_fingerprint
from identity.views import apply_trino_views_duckdb

REPO_ROOT = Path(__file__).resolve().parents[3]


def _extract_be_sql_tuple(var_name: str) -> set[str]:
    text = (REPO_ROOT / "identity" / "backbone_extract.py").read_text(encoding="utf-8")
    for ln in text.splitlines():
        s = ln.strip()
        if s.startswith(f'{var_name} = "('):
            val = s.split("=", 1)[1].strip()
            return set(ast.literal_eval(ast.literal_eval(val)))
    raise AssertionError(f"Could not find {var_name} in backbone_extract.py")


def test_wave2_competition_registry_parity_and_isolation() -> None:
    tiers = load_competition_tiers()
    overrides = tiers["competition_tier_overrides"]

    # Regional TM country labels normalize to INT
    for raw in ("Americas", "NORTH-AMERICA", "SOUTH-AMERICA", "CENTRAL AMERICA"):
        assert normalize_country_code(raw) == "INT"

    # Exact AST set parity between daily_extract.py and backbone_extract.py
    assert set(SOFASCORE_COMP_IDS) == _extract_be_sql_tuple("ss_tids")
    assert set(FOTMOB_COMP_IDS) == _extract_be_sql_tuple("fm_cids")
    assert set(WHOSCORED_COMP_IDS) == _extract_be_sql_tuple("ws_cids")
    assert set(ESPN_COMP_SLUGS) == _extract_be_sql_tuple("espn_slugs")
    assert set(FBREF_COMP_IDS) == _extract_be_sql_tuple("fb_cids")
    assert set(TM_COMP_IDS) == _extract_be_sql_tuple("tm_cids")

    # WhoScored league filter present in both extractors (Wave 1 follow-up #2)
    de_src = (REPO_ROOT / "identity" / "daily_extract.py").read_text(encoding="utf-8")
    be_src = (REPO_ROOT / "identity" / "backbone_extract.py").read_text(encoding="utf-8")
    assert "WHERE league IN {ws_cids}" in de_src
    assert "WHERE league IN {ws_cids}" in be_src

    # Verify zero duplicate keys in KNOWN_COMPETITION_MAP and TEAM_ALIAS_EXPANSIONS
    bm_tree = ast.parse((REPO_ROOT / "identity" / "backbone_models.py").read_text(encoding="utf-8"))
    for target_name in ("KNOWN_COMPETITION_MAP", "TEAM_ALIAS_EXPANSIONS"):
        node = next(
            n for n in bm_tree.body if isinstance(n, ast.AnnAssign) and getattr(n.target, "id", None) == target_name
        )
        keys = [ast.literal_eval(k) for k in node.value.keys]
        assert len(keys) == len(set(keys)), f"Duplicate keys in {target_name}"

    # Zero duplicate source IDs under the same (source_system, canonical_key)
    seen: dict[tuple[str, str], str] = {}
    for (src, cid), meta in KNOWN_COMPETITION_MAP.items():
        pair = (src, meta["canonical_key"])
        assert pair not in seen, f"Duplicate {pair}: {seen[pair]} vs {cid}"
        seen[pair] = cid

    # Representative Wave 2 competitions across all 8 countries + continental/FIFA
    expected_entries = (
        (("sofascore", "325"), "BRA-Serie A", 1, "BRA", "senior"),
        (("transfermarkt", "BRA2"), "BRA-Serie B", 2, "BRA", "senior"),
        (("espn", "bra.copa_do_brazil"), "BRA-Copa do Brasil", 1, "BRA", "senior"),
        (("sofascore", "155"), "ARG-Liga Profesional", 1, "ARG", "senior"),
        (("fotmob", "112"), "ARG-Liga Profesional", 1, "ARG", "senior"),
        (("sofascore", "1347"), "ARG-Primera B Metropolitana", 3, "ARG", "senior"),
        (("sofascore", "11539"), "COL-Primera A", 1, "COL", "senior"),
        (("sofascore", "11536"), "COL-Primera A Clausura", 1, "COL", "senior"),
        (("transfermarkt", "COL1"), "COL-Primera A Clausura", 1, "COL", "senior"),
        (("fotmob", "161"), "URU-Primera Division", 1, "URU", "senior"),
        (("sofascore", "11621"), "MEX-Liga MX", 1, "MEX", "senior"),
        (("sofascore", "11620"), "MEX-Liga MX Clausura", 1, "MEX", "senior"),
        (("transfermarkt", "MEX1"), "MEX-Liga MX Clausura", 1, "MEX", "senior"),
        (("sofascore", "11612"), "MEX-Liga de Expansion MX Clausura", 2, "MEX", "senior"),
        (("sofascore", "242"), "USA-MLS", 1, "USA", "senior"),
        (("sofascore", "18641"), "USA-MLS Next Pro", 1, "USA", "reserve"),
        (("fotmob", "10282"), "USA-MLS Next Pro", 1, "USA", "reserve"),
        (("transfermarkt", "MNP3"), "USA-MLS Next Pro", 1, "USA", "reserve"),
        (("fbref", "70"), "KSA-Saudi Pro League", 1, "KSA", "senior"),
        (("sofascore", "196"), "JPN-J1 League", 1, "JPN", "senior"),
        (("transfermarkt", "CLI"), "CONMEBOL-Copa Libertadores", 1, "INT", "senior"),
        (("transfermarkt", "CS"), "CONMEBOL-Copa Sudamericana", 1, "INT", "senior"),
        (("espn", "conmebol.recopa"), "CONMEBOL-Recopa Sudamericana", 1, "INT", "senior"),
        (("transfermarkt", "CCL"), "CONCACAF-Champions Cup", 1, "INT", "senior"),
        (("transfermarkt", "USMX"), "CONCACAF-Leagues Cup", 1, "INT", "senior"),
        (("transfermarkt", "CAMC"), "CONCACAF-Campeones Cup", 1, "INT", "senior"),
        (("espn", "afc.champions"), "AFC-Champions League Elite", 1, "INT", "senior"),
        (("fotmob", "9469"), "AFC-Champions League Two", 1, "INT", "senior"),
        (("espn", "fifa.cwc"), "FIFA-Club World Cup", 1, "INT", "senior"),
        (("fotmob", "10703"), "FIFA-Intercontinental Cup", 1, "INT", "senior"),
    )
    for (src, cid), ck, tier, cc, age_group in expected_entries:
        ctx = infer_competition_context(
            CompetitionInput(
                source_system=src,
                source_competition_id=cid,
                competition_name="Americas" if src == "transfermarkt" else cid,
                country_raw="Americas" if cc == "INT" else None,
            )
        )
        assert ctx.canonical_key_hint == ck
        assert ctx.tier == tier
        assert ctx.country_code == cc
        assert ctx.age_group == age_group
        assert ck in overrides
        assert overrides[ck]["age_group"] == age_group
        assert overrides[ck]["tier"] == tier

    # All Wave 2 continental prefixes resolve country_code='INT' even without KNOWN_COMPETITION_MAP hit
    for prefix_key in ("CONMEBOL-Test", "CONCACAF-Test", "AFC-Test", "CAF-Test", "OFC-Test"):
        ctx = infer_competition_context(
            CompetitionInput(
                source_system="sofascore",
                source_competition_id="999999999",
                competition_name="Test Cup",
                country_raw=None,
                canonical_competition_id_hint=prefix_key,
            )
        )
        assert ctx.country_code == "INT"


def test_al_wahda_fc_ii_guard_vs_real_reserve_team() -> None:
    acle_ctx = infer_competition_context(
        CompetitionInput("sofascore", "463", "AFC Champions League Elite", competition_type_raw="international_club")
    )
    open_cup_ctx = infer_competition_context(
        CompetitionInput("sofascore", "495", "US Open Cup", country_raw="USA", competition_type_raw="cup")
    )

    p_wahda = derive_team_profile(
        TeamInput("sofascore", "264115", "Al-Wahda FC II", competition_ids=("463",)),
        {"463": acle_ctx},
    )
    assert p_wahda.team_kind == "first"
    assert p_wahda.age_group == "senior"

    p_miami_ii = derive_team_profile(
        TeamInput("sofascore", "999001", "Inter Miami CF II", competition_ids=("495",)),
        {"495": open_cup_ctx},
    )
    assert p_miami_ii.team_kind == "reserve"
    assert p_miami_ii.age_group == "reserve"


def test_espn_calendar_and_split_season_normalization() -> None:
    assert _infer_espn_season_format_hint("bra.1", "2025") == "calendar_year"
    assert _infer_espn_season_format_hint("arg.1", "2026") == "calendar_year"
    assert _infer_espn_season_format_hint("jpn.1", "2025") == "calendar_year"
    assert _infer_espn_season_format_hint("jpn.1", "2627") == "split_year"
    assert _infer_espn_season_format_hint("bra.supercopa_do_brazil", "2526") == "split_year"
    assert _infer_espn_season_format_hint("eng.1", "") == "split_year"
    assert _infer_espn_season_format_hint("usa.1", "") == "calendar_year"

    assert normalize_season_phase(
        SeasonInput("espn", "bra.1", "2025:2025", "2025", season_year=2025, season_format_hint="calendar_year")
    )[:3] == ("2025", "full", "calendar_year")
    assert normalize_season_phase(
        SeasonInput("espn", "arg.1", "2026:2026", "2026", season_year=2026, season_format_hint="calendar_year")
    )[:3] == ("2026", "full", "calendar_year")
    assert normalize_season_phase(
        SeasonInput("espn", "jpn.1", "2025:2025", "2025", season_year=2025, season_format_hint="calendar_year")
    )[:3] == ("2025", "full", "calendar_year")
    assert normalize_season_phase(
        SeasonInput("espn", "jpn.1", "2026:2627", "2627", season_year=2026, season_format_hint="split_year")
    )[:3] == ("2026-27", "full", "split_year")
    assert normalize_season_phase(
        SeasonInput("espn", "bra.supercopa_do_brazil", "2026:2526", "2526", season_year=2026, season_format_hint="split_year")
    )[:3] == ("2025-26", "full", "split_year")
    assert normalize_season_phase(
        SeasonInput("espn", "eng.1", "2025", "2025", season_year=2025, season_format_hint="split_year")
    )[:3] == ("2025-26", "full", "split_year")


def test_mex_liga_mx_split_apertura_clausura_3src_and_zero_diff_replay(tmp_path: Path) -> None:
    comps = [
        CompetitionInput("sofascore", "11621", "Liga MX, Apertura", country_raw="MX"),
        CompetitionInput("sofascore", "11620", "Liga MX, Clausura", country_raw="MX"),
        CompetitionInput("fotmob", "230", "Liga MX", country_raw="MEX"),
        CompetitionInput("espn", "mex.1", "mex.1"),
        CompetitionInput("transfermarkt", "MEXA", "Liga MX Apertura", country_raw="Mexico"),
        CompetitionInput("transfermarkt", "MEX1", "Liga MX Clausura", country_raw="Mexico"),
    ]
    seasons = [
        SeasonInput("sofascore", "11621", "ss_ap", "2526"),
        SeasonInput("sofascore", "11620", "ss_cl", "2526"),
        SeasonInput("fotmob", "230", "2025/2026 - Apertura", "2025/2026 - Apertura", parent_season_key="2025/2026", season_part="Apertura"),
        SeasonInput("fotmob", "230", "2025/2026 - Clausura", "2025/2026 - Clausura", parent_season_key="2025/2026", season_part="Clausura"),
        SeasonInput("espn", "mex.1", "2025:2526", "2526", season_year=2025, season_format_hint="split_year"),
        SeasonInput("transfermarkt", "MEXA", "2025", "2526", season_format_hint="split_year"),
        SeasonInput("transfermarkt", "MEX1", "2025", "2526", season_format_hint="split_year"),
    ]
    teams = [
        TeamInput("sofascore", "s1", "CF Monterrey", country_raw="MX", competition_ids=("11621", "11620")),
        TeamInput("sofascore", "s2", "Tigres UANL", country_raw="MX", competition_ids=("11621", "11620")),
        TeamInput("sofascore", "s3", "Club América", country_raw="MX", competition_ids=("11621", "11620")),
        TeamInput("fotmob", "f1", "Monterrey", country_raw="MEX", competition_ids=("230",)),
        TeamInput("fotmob", "f2", "Tigres", country_raw="MEX", competition_ids=("230",)),
        TeamInput("fotmob", "f3", "CF America", country_raw="MEX", competition_ids=("230",)),
        TeamInput("espn", "e1", "Rayados", competition_ids=("mex.1",)),
        TeamInput("espn", "e2", "Tigres UANL", competition_ids=("mex.1",)),
        TeamInput("espn", "e3", "Club América", competition_ids=("mex.1",)),
        TeamInput("transfermarkt", "t1", "CF Monterrey", country_raw="Mexico", competition_ids=("MEXA", "MEX1"), season_refs=(("MEXA", "2025"), ("MEX1", "2025"))),
        TeamInput("transfermarkt", "t2", "Tigres UANL", country_raw="Mexico", competition_ids=("MEXA", "MEX1"), season_refs=(("MEXA", "2025"), ("MEX1", "2025"))),
        TeamInput("transfermarkt", "t3", "CF América", country_raw="Mexico", competition_ids=("MEXA", "MEX1"), season_refs=(("MEXA", "2025"), ("MEX1", "2025"))),
    ]
    # 3 Apertura matches + 3 Clausura matches across SS, FM, ESPN (all 3 match sources!)
    matches = [
        # Apertura
        MatchInput("sofascore", "sa1", "11621", "ss_ap", "s1", "CF Monterrey", "s2", "Tigres UANL", "2025-08-01", home_score_regular=2, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("sofascore", "sa2", "11621", "ss_ap", "s2", "Tigres UANL", "s3", "Club América", "2025-08-08", home_score_regular=1, away_score_regular=0, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("sofascore", "sa3", "11621", "ss_ap", "s3", "Club América", "s1", "CF Monterrey", "2025-08-15", home_score_regular=3, away_score_regular=2, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "fa1", "230", "2025/2026 - Apertura", "f1", "Monterrey", "f2", "Tigres", "2025-08-01", home_score_regular=2, away_score_regular=1, raw_status="fulltime"),
        MatchInput("fotmob", "fa2", "230", "2025/2026 - Apertura", "f2", "Tigres", "f3", "CF America", "2025-08-08", home_score_regular=1, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fa3", "230", "2025/2026 - Apertura", "f3", "CF America", "f1", "Monterrey", "2025-08-15", home_score_regular=3, away_score_regular=2, raw_status="fulltime"),
        MatchInput("espn", "ea1", "mex.1", "2025:2526", "e1", "Rayados", "e2", "Tigres UANL", "2025-08-01", home_score_regular=2, away_score_regular=1, raw_status="STATUS_FULL_TIME", season_year=2025),
        MatchInput("espn", "ea2", "mex.1", "2025:2526", "e2", "Tigres UANL", "e3", "Club América", "2025-08-08", home_score_regular=1, away_score_regular=0, raw_status="STATUS_FULL_TIME", season_year=2025),
        MatchInput("espn", "ea3", "mex.1", "2025:2526", "e3", "Club América", "e1", "Rayados", "2025-08-15", home_score_regular=3, away_score_regular=2, raw_status="STATUS_FULL_TIME", season_year=2025),
        # Clausura
        MatchInput("sofascore", "sc1", "11620", "ss_cl", "s2", "Tigres UANL", "s1", "CF Monterrey", "2026-02-01", home_score_regular=0, away_score_regular=0, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("sofascore", "sc2", "11620", "ss_cl", "s3", "Club América", "s2", "Tigres UANL", "2026-02-08", home_score_regular=2, away_score_regular=0, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("sofascore", "sc3", "11620", "ss_cl", "s1", "CF Monterrey", "s3", "Club América", "2026-02-15", home_score_regular=1, away_score_regular=2, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "fc1", "230", "2025/2026 - Clausura", "f2", "Tigres", "f1", "Monterrey", "2026-02-01", home_score_regular=0, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fc2", "230", "2025/2026 - Clausura", "f3", "CF America", "f2", "Tigres", "2026-02-08", home_score_regular=2, away_score_regular=0, raw_status="fulltime"),
        MatchInput("fotmob", "fc3", "230", "2025/2026 - Clausura", "f1", "Monterrey", "f3", "CF America", "2026-02-15", home_score_regular=1, away_score_regular=2, raw_status="fulltime"),
        MatchInput("espn", "ec1", "mex.1", "2025:2526", "e2", "Tigres UANL", "e1", "Rayados", "2026-02-01", home_score_regular=0, away_score_regular=0, raw_status="STATUS_FULL_TIME", season_year=2025),
        MatchInput("espn", "ec2", "mex.1", "2025:2526", "e3", "Club América", "e2", "Tigres UANL", "2026-02-08", home_score_regular=2, away_score_regular=0, raw_status="STATUS_FULL_TIME", season_year=2025),
        MatchInput("espn", "ec3", "mex.1", "2025:2526", "e1", "Rayados", "e3", "Club América", "2026-02-15", home_score_regular=1, away_score_regular=2, raw_status="STATUS_FULL_TIME", season_year=2025),
    ]

    with IdentityStore(tmp_path / "mex.duckdb") as store:
        res1 = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
            run_id="t_mex_p1",
            verify_invariants=True,
        )
        assert res1.invariants["all_ok"] is True
        assert res1.invariants["same_source_duplicate_violations"] == 0
        assert res1.team_clusters == 3
        apply_trino_views_duckdb(store.con)
        rows = store.con.execute("SELECT source_count FROM v_match_cross_source ORDER BY 1").fetchall()
        assert rows == [(3,), (3,), (3,), (3,), (3,), (3,)]

        fp1 = compute_full_store_fingerprint(store)
        res2 = run_backbone_resolution(
            store,
            competitions=comps,
            seasons=seasons,
            teams=teams,
            matches=matches,
            use_reep_evidence=False,
            run_id="t_mex_p2",
            verify_invariants=True,
        )
        assert res2.invariants["all_ok"] is True
        assert compute_full_store_fingerprint(store) == fp1


def test_wave1_followups_and_algorithm_version_040(tmp_path: Path) -> None:
    # 1. STATUS_SUSPENDED must not trigger PEN branch in normalize_espn_scores
    assert normalize_espn_scores(1, 0, 0, 0, "STATUS_SUSPENDED") == (1, 0, 0, 0)
    assert normalize_espn_scores(2, 2, 5, 4, "STATUS_FINAL_PEN") == (2, 2, 2, 2)
    assert normalize_espn_scores(2, 2, 5, 4, "STATUS_PENALTIES") == (2, 2, 2, 2)

    # 2. --max-existing-merge-share must be validated in [0.0, 1.0]
    for bad in ("-0.01", "1.5", "nan", "inf"):
        with pytest.raises(ValueError, match="max-existing-merge-share"):
            daily_runner.main(
                [
                    "run",
                    "--dry-run",
                    "--state-db",
                    str(tmp_path / "s.duckdb"),
                    "--max-existing-merge-share",
                    bad,
                ]
            )

    # 3. Consistent algorithm_version == identity-p4b-0.4.0 across all 6 production modules
    assert inspect.signature(daily_extract.capture_live_input_manifest).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert pipeline.IncrementalPipelineConfig(
        state_db_path=tmp_path / "s.duckdb",
        spill_dir=tmp_path / "sp",
        human_backup_dir=tmp_path / "hb",
    ).algorithm_version == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.merge_keep_older).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.split_entity).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.apply_manual_override).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.enforce_manual_overrides).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.retire_female_scope).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(lifecycle.dismiss_superseded_open_reviews).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(review_cli.restore_human_decisions_archive).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    assert inspect.signature(writer.IdentityIcebergWriter.publish_store).parameters["algorithm_version"].default == "identity-p4b-0.4.0"
    dr_src = (REPO_ROOT / "identity" / "daily_runner.py").read_text(encoding="utf-8")
    assert '"identity-p4b-0.3.0"' not in dr_src
    assert '"identity-p4b-0.4.0"' in dr_src


def test_streaming_typed_parquet_writer_and_empty_and_cleanup(tmp_path: Path) -> None:
    import pyarrow.parquet as pq

    # Multi-batch flush
    stream_path = tmp_path / "lineups_stream.parquet"
    sample_rows = [
        {
            "source_system": "sofascore",
            "source_match_id": str(100 + i),
            "canonical_match_id": f"m_{i}",
            "season_key": "2026",
            "source_team_id": "1",
            "canonical_team_id": "t_1",
            "team_side": "home",
            "source_player_id": str(200 + i),
            "local_player_key": None,
            "player_name": f"Player {i}",
            "shirt_number": 10 + i,
            "is_starter": True,
            "goals": i,
            "match_date_utc": "2026-05-01",
        }
        for i in range(5)
    ]
    with daily_extract._StreamingTypedParquetWriter(stream_path, "lineups", batch_size=2) as w:
        for r in sample_rows:
            w.append(r)
    assert w.total_rows == 5
    tbl = pq.read_table(stream_path)
    assert tbl.num_rows == 5
    assert tbl.schema.equals(daily_extract._EMPTY_SCHEMAS["lineups"])
    assert tbl.column("source_match_id").to_pylist() == ["100", "101", "102", "103", "104"]

    # Empty 0-row schema fidelity
    empty_stream = tmp_path / "lineups_empty_stream.parquet"
    empty_ref = tmp_path / "lineups_empty_ref.parquet"
    daily_extract._write_typed_parquet([], empty_ref, "lineups")
    with daily_extract._StreamingTypedParquetWriter(empty_stream, "lineups", batch_size=2) as w_empty:
        pass
    assert w_empty.total_rows == 0
    assert pq.read_table(empty_stream).schema.equals(pq.read_table(empty_ref).schema)
    assert pq.read_table(empty_stream).num_rows == 0

    # Atomic cleanup of .tmp file on exception
    err_path = tmp_path / "lineups_err.parquet"
    with pytest.raises(RuntimeError, match="boom"):
        with daily_extract._StreamingTypedParquetWriter(err_path, "lineups", batch_size=2) as w_err:
            w_err.append(sample_rows[0])
            w_err.append(sample_rows[1])
            raise RuntimeError("boom")
    assert not err_path.exists()
    assert list(tmp_path.glob(".lineups_err.parquet.tmp.*")) == []


def test_extract_p2_players_live_multi_chunk_dedups_profile_queries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pyarrow.parquet as pq

    from identity.backbone import run_backbone_resolution

    comps = [
        CompetitionInput("sofascore", "325", "Brasileirao", country_raw="BR", gender_raw="male", age_group_raw="senior", competition_type_raw="league"),
        CompetitionInput("fotmob", "268", "Brasileirao", country_raw="BR", gender_raw="male", age_group_raw="senior", competition_type_raw="league"),
    ]
    seasons = [
        SeasonInput("sofascore", "325", "2026", "2026", season_format_hint="calendar_year"),
        SeasonInput("fotmob", "268", "2026", "2026", season_format_hint="calendar_year"),
    ]
    teams = [
        TeamInput("sofascore", "1", "Flamengo", country_raw="BR", gender_raw="male", competition_ids=("325",)),
        TeamInput("sofascore", "2", "Palmeiras", country_raw="BR", gender_raw="male", competition_ids=("325",)),
        TeamInput("fotmob", "10", "Flamengo", country_raw="BR", gender_raw="male", competition_ids=("268",)),
        TeamInput("fotmob", "20", "Palmeiras", country_raw="BR", gender_raw="male", competition_ids=("268",)),
    ]
    matches = [
        MatchInput("sofascore", "1001", "325", "2026", "1", "Flamengo", "2", "Palmeiras", "2026-05-01", home_score_regular=2, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("sofascore", "1002", "325", "2026", "2", "Palmeiras", "1", "Flamengo", "2026-05-08", home_score_regular=0, away_score_regular=1, raw_status="finished", raw_status_detail="Ended"),
        MatchInput("fotmob", "2001", "268", "2026", "10", "Flamengo", "20", "Palmeiras", "2026-05-01", home_score_regular=2, away_score_regular=1, raw_status="fulltime"),
        MatchInput("fotmob", "2002", "268", "2026", "20", "Palmeiras", "10", "Flamengo", "2026-05-08", home_score_regular=0, away_score_regular=1, raw_status="fulltime"),
    ]

    class _FakeTrino:
        def __init__(self) -> None:
            self.profile_calls: list[tuple[str, list[str]]] = []

        def query_batched(self, sql: str, ids, cols, *, is_int: bool = False, batch_size: int = 400):
            id_set = {str(x) for x in ids}
            if "sofascore_match_lineups" in sql:
                rows = [
                    {"mid": "1001", "tid": "1", "side": "home", "pid": "777", "pname": "Pedro", "pos": "F", "shirt": "9", "jersey": "9", "starter": "true", "unused": "false", "issub": "false", "pstatus": "played"},
                    {"mid": "1002", "tid": "1", "side": "away", "pid": "777", "pname": "Pedro", "pos": "F", "shirt": "9", "jersey": "9", "starter": "true", "unused": "false", "issub": "false", "pstatus": "played"},
                ]
                return [r for r in rows if r["mid"] in id_set]
            if "sofascore_player_profiles" in sql:
                self.profile_calls.append(("sofascore", sorted(id_set)))
                return [{"pid": "777", "pname": "Pedro", "dob": "1997-06-20", "gender": "M", "c3": "BRA", "c2": "BR"}]
            if "fotmob_match_lineups" in sql:
                rows = [
                    {"mid": "2001", "tid": "10", "side": "home", "pid": "888", "lkey": None, "opta": None, "pname": "Pedro", "shirt": "9", "posid": "105", "uposid": "105", "role": "starter", "age": "28", "cc": "BRA", "subin": None, "subout": None},
                    {"mid": "2002", "tid": "10", "side": "away", "pid": "888", "lkey": None, "opta": None, "pname": "Pedro", "shirt": "9", "posid": "105", "uposid": "105", "role": "starter", "age": "28", "cc": "BRA", "subin": None, "subout": None},
                ]
                return [r for r in rows if r["mid"] in id_set]
            if "fotmob_players" in sql:
                self.profile_calls.append(("fotmob", sorted(id_set)))
                return [{"pid": "888", "pname": "Pedro", "dob": "1997-06-20", "gender": "male", "cc": "BRA"}]
            return []

    orig_chunks = daily_extract._iter_id_chunks
    monkeypatch.setattr(daily_extract, "_iter_id_chunks", lambda ids, chunk_size=2400: orig_chunks(ids, chunk_size=1))

    fake = _FakeTrino()
    with IdentityStore(tmp_path / "p2.duckdb") as store:
        run_backbone_resolution(store, competitions=comps, seasons=seasons, teams=teams, matches=matches, run_id="t_p2_bb")
        counts = daily_extract.extract_p2_players_live(
            fake, store, tmp_path / "p2_out", daily_extract.DailySliceConfig(only_multi_source_matches=False)
        )
    assert counts == {"lineup_slots": 4, "player_profiles": 2}
    # Each unique player_id queried from profiles table exactly ONCE across 2 match chunks
    assert fake.profile_calls == [("sofascore", ["777"]), ("fotmob", ["888"])]
    assert pq.read_table(tmp_path / "p2_out" / "lineups.parquet").num_rows == 4
    assert pq.read_table(tmp_path / "p2_out" / "player_profiles.parquet").num_rows == 2


def test_identity_store_trim_memory_preserves_data_and_limit(tmp_path: Path) -> None:
    for db_arg in (":memory:", tmp_path / "trim.duckdb"):
        with IdentityStore(db_arg, memory_limit="1GB") as store:
            store.con.execute("CREATE TABLE _t (x INT)")
            store.con.execute("INSERT INTO _t VALUES (1), (2), (3)")
            store.trim_memory()
            assert store.con.execute("SELECT COUNT(*) FROM _t").fetchone()[0] == 3
            assert store.con.execute("SELECT value FROM duckdb_settings() WHERE name = 'memory_limit'").fetchone()[0] == "953.6 MiB"


def test_p2_memory_optimizations_slots_features_and_chunked_bulk_insert() -> None:
    import duckdb

    from identity.player_models import LineupSlotInput, SlotAssignment
    from identity.players import score_slot_pair
    from identity.store import _bulk_insert_pyrows

    a = LineupSlotInput(
        source_system="sofascore",
        source_match_id="1",
        canonical_match_id="m_1",
        season_key="2026",
        source_team_id="10",
        canonical_team_id="t_10",
        team_side="home",
        source_player_id="100",
        local_player_key=None,
        player_name="Lucas Paquetá",
        shirt_number=10,
        is_starter=True,
        dob="1997-08-27",
        dob_source_field="sofascore.date_of_birth",
    )
    b = LineupSlotInput(
        source_system="fotmob",
        source_match_id="2",
        canonical_match_id="m_1",
        season_key="2026",
        source_team_id="20",
        canonical_team_id="t_10",
        team_side="home",
        source_player_id="200",
        local_player_key=None,
        player_name="Lucas Paqueta",
        shirt_number=10,
        is_starter=True,
        dob="1997-08-27",
        dob_source_field="fotmob.birth_date",
    )
    ps_full = score_slot_pair(a, b, include_features=True)
    ps_lean = score_slot_pair(a, b, include_features=False)
    assert ps_lean.score == ps_full.score
    assert ps_lean.veto_code == ps_full.veto_code
    assert ps_lean.review_reason == ps_full.review_reason
    assert ps_full.features != {}
    assert ps_lean.features == {}
    assert not hasattr(ps_lean, "__dict__")
    assert hasattr(ps_lean, "__slots__")
    assert "__dict__" not in SlotAssignment.__slots__
    assert hasattr(SlotAssignment, "__slots__")

    # Verify chunked _bulk_insert_pyrows inserts all rows cleanly across chunk boundaries
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE TABLE _bk (id BIGINT, flag BOOLEAN, name VARCHAR)")
        rows = [(i, (i % 2 == 0), f"n_{i}") for i in range(7)]
        _bulk_insert_pyrows(con, "_bk", ("id", "flag", "name"), rows, chunk_size=3)
        assert con.execute("SELECT COUNT(*), MIN(id), MAX(id) FROM _bk").fetchone() == (7, 0, 6)
    finally:
        con.close()

    # Verify _is_opposing_team_buckets accepts bare str, tuple, and set identically
    from identity.players import _is_opposing_team_buckets

    assert _is_opposing_team_buckets("team:tem_1", "team:tem_2") is True
    assert _is_opposing_team_buckets("team:tem_1", "team:tem_1") is False
    assert _is_opposing_team_buckets(("team:tem_1",), {"team:tem_2"}) is True
    assert _is_opposing_team_buckets("raw:fbref:x", "team:tem_2") is False

    # Verify trim_memory clears cached _active_keys_index
    with IdentityStore(":memory:") as st:
        st._active_keys_index = ({}, {}, {})
        st.trim_memory()
        assert st._active_keys_index is None
