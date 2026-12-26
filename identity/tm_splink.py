"""Splink probabilistic tail scorer for Transfermarkt players on DuckDB (#2886).

STRICT SEPARATION OF CONCERNS:
- Splink acts ONLY as a calibrated Fellegi-Sunter probability scorer (with term-frequency
  adjustments and EM training) for the unmatched "tail" of players without squad overlap.
- Splink NEVER allocates canonical IDs, NEVER applies merge policies, and NEVER overrides
  hard vetoes (all decisions live in `identity.tm_players` and `identity.store`).
"""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

import duckdb
import pandas as pd
import splink
import splink.comparison_library as cl
import splink.comparison_level_library as cll
from splink import DuckDBAPI, Linker, SettingsCreator, block_on

from identity.player_models import parse_person_name

SPLINK_MODEL_VERSION = "splink-fellegi-sunter-v1"


@dataclass(frozen=True)
class SplinkPlayerRecord:
    """Normalized player feature row passed into Splink link_only scoring."""

    unique_id: str
    name_norm: str
    surname: str
    first_name: str
    dob_confirmed: str | None  # YYYY-MM-DD strictly non-Jan1; NULL otherwise
    birth_year: int | None
    nat: str | None
    pos_group: str | None
    height_cm: int | None


@dataclass(frozen=True)
class SplinkCandidatePair:
    """Calibrated probability output for one (tm_unique_id, canon_unique_id) pair."""

    tm_unique_id: str
    canon_unique_id: str
    match_probability: float
    match_weight: float
    margin_vs_second: float
    model_version: str
    splink_version: str
    comparison_levels: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SplinkScoringResult:
    """Result envelope returned by the Splink tail scorer."""

    candidates: list[SplinkCandidatePair]
    model_version: str
    splink_version: str
    em_sessions_run: int
    prior_probability: float
    left_rows: int
    right_rows: int


def make_splink_record(
    *,
    unique_id: str,
    player_name: str | None,
    dob: str | None,
    dob_source_field: str | None = None,
    birth_year: int | None = None,
    nationality_code: str | None = None,
    position_group: str | None = None,
    height_cm: int | None = None,
) -> SplinkPlayerRecord:
    """Build a Splink-ready record, masking Jan-1 placeholder DOBs and FBref year-only fields."""
    parsed = parse_person_name(player_name)
    tokens = parsed.core_tokens
    surname = tokens[-1] if tokens else (parsed.normalized or "")
    first_name = tokens[0] if tokens else ""

    dob_clean: str | None = None
    field_l = (dob_source_field or "").strip().lower()
    if dob and field_l != "fbref.birth_year":
        ds = str(dob).strip()[:10]
        if len(ds) == 10 and ds[4] == "-" and ds[7] == "-" and not ds.endswith("-01-01"):
            dob_clean = ds

    by = birth_year
    if by is None and dob and len(str(dob).strip()) >= 4 and str(dob).strip()[:4].isdigit():
        by = int(str(dob).strip()[:4])

    pos = (position_group or "").strip().upper() or None
    if pos in ("UNKNOWN", "SUB"):
        pos = None

    nat = (nationality_code or "").strip().upper() or None
    h = int(height_cm) if height_cm is not None and 140 <= int(height_cm) <= 220 else None

    return SplinkPlayerRecord(
        unique_id=str(unique_id),
        name_norm=parsed.normalized,
        surname=surname,
        first_name=first_name,
        dob_confirmed=dob_clean,
        birth_year=by,
        nat=nat,
        pos_group=pos,
        height_cm=h,
    )


def _records_to_df(records: Sequence[SplinkPlayerRecord]) -> pd.DataFrame:
    rows = [
        {
            "unique_id": r.unique_id,
            "name_norm": r.name_norm or None,
            "surname": r.surname or None,
            "first_name": r.first_name or None,
            "dob_confirmed": r.dob_confirmed,
            "birth_year": r.birth_year,
            "nat": r.nat,
            "pos_group": r.pos_group,
            "height_cm": r.height_cm,
        }
        for r in sorted(records, key=lambda x: x.unique_id)
    ]
    df = pd.DataFrame(rows)
    df["birth_year"] = pd.array(df["birth_year"], dtype="Int64")
    df["height_cm"] = pd.array(df["height_cm"], dtype="Int64")
    return df


def _build_settings(prior_prob: float) -> SettingsCreator:
    return SettingsCreator(
        link_type="link_only",
        probability_two_random_records_match=float(prior_prob),
        blocking_rules_to_generate_predictions=[
            block_on("dob_confirmed"),
            block_on("surname", "birth_year"),
            block_on("surname", "nat"),
        ],
        comparisons=[
            cl.JaroWinklerAtThresholds("name_norm", [0.95, 0.88, 0.78]).configure(
                term_frequency_adjustments=True
            ),
            cl.ExactMatch("dob_confirmed").configure(term_frequency_adjustments=True),
            cl.ExactMatch("birth_year"),
            cl.ExactMatch("nat").configure(term_frequency_adjustments=True),
            cl.ExactMatch("pos_group"),
            cl.CustomComparison(
                output_column_name="height_cm",
                comparison_levels=[
                    cll.NullLevel("height_cm"),
                    cll.CustomLevel(
                        "ABS(height_cm_l - height_cm_r) <= 2",
                        label_for_charts="Height within 2cm",
                    ),
                    cll.CustomLevel(
                        "ABS(height_cm_l - height_cm_r) <= 5",
                        label_for_charts="Height within 5cm",
                    ),
                    cll.ElseLevel(),
                ],
            ),
        ],
        retain_intermediate_calculation_columns=True,
    )


def _apply_safe_fallback_priors(linker: Linker) -> None:
    """Fill sensible Fellegi-Sunter m/u priors for any levels not observed during EM."""
    fallback_m: dict[str, dict[int, float]] = {
        "name_norm": {3: 0.72, 2: 0.16, 1: 0.08, 0: 0.04},
        "dob_confirmed": {1: 0.985, 0: 0.015},
        "birth_year": {1: 0.98, 0: 0.02},
        "nat": {1: 0.92, 0: 0.08},
        "pos_group": {1: 0.86, 0: 0.14},
        "height_cm": {3: 0.82, 2: 0.12, 1: 0.06},
    }
    fallback_u: dict[str, dict[int, float]] = {
        "name_norm": {3: 0.0005, 2: 0.002, 1: 0.015, 0: 0.9825},
        "dob_confirmed": {1: 0.00012, 0: 0.99988},
        "birth_year": {1: 0.045, 0: 0.955},
        "nat": {1: 0.05, 0: 0.95},
        "pos_group": {1: 0.28, 0: 0.72},
        "height_cm": {3: 0.22, 2: 0.26, 1: 0.52},
    }
    try:
        settings_obj = linker._settings_obj
        for comp in settings_obj.comparisons:
            cname = comp.output_column_name
            fm = fallback_m.get(cname, {})
            fu = fallback_u.get(cname, {})
            for lvl in comp.comparison_levels:
                if lvl.is_null_level:
                    continue
                cv = lvl.comparison_vector_value
                if lvl.m_probability is None and cv in fm:
                    lvl.m_probability = fm[cv]
                if lvl.u_probability is None and cv in fu:
                    lvl.u_probability = fu[cv]
    except Exception:
        # Leave Splink's own defaults if internal attribute layout changes.
        pass


def score_tm_tail_with_splink(
    tm_records: Sequence[SplinkPlayerRecord],
    canon_records: Sequence[SplinkPlayerRecord],
    *,
    min_probability: float = 0.50,
    memory_limit: str = "2GB",
    threads: int = 4,
    spill_dir: Path | None = None,
    seed: int = 20261226,
    max_u_pairs: int = 200_000,
) -> SplinkScoringResult:
    """Run Splink Fellegi-Sunter + TF + EM link_only scoring on unmatched tail players.

    Returns calibrated candidate probabilities and margin_vs_second.
    Never allocates entity IDs or applies merge decisions.
    """
    if not tm_records or not canon_records:
        return SplinkScoringResult(
            candidates=[],
            model_version=SPLINK_MODEL_VERSION,
            splink_version=str(splink.__version__),
            em_sessions_run=0,
            prior_probability=0.0,
            left_rows=len(tm_records),
            right_rows=len(canon_records),
        )

    df_l = _records_to_df(tm_records)
    df_r = _records_to_df(canon_records)

    con = duckdb.connect(":memory:")
    try:
        con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute(f"SET threads = {int(threads)}")
        con.execute("SET preserve_insertion_order = false")
        if spill_dir is not None:
            spill_dir.mkdir(parents=True, exist_ok=True)
            safe_dir = str(spill_dir).replace("'", "''")
            con.execute(f"SET temp_directory = '{safe_dir}'")

        db_api = DuckDBAPI(connection=con)
        sdf_l = db_api.register(df_l, table_name="tm_tail")
        sdf_r = db_api.register(df_r, table_name="canon_tail")

        default_prior = min(
            0.05,
            max(1e-5, 0.35 / float(max(len(df_l), len(df_r), 1))),
        )
        settings = _build_settings(default_prior)
        linker = Linker([sdf_l, sdf_r], settings, log_level=logging.WARNING)

        # Estimate prior probability deterministically when dataset is large enough.
        prior_prob = default_prior
        if len(df_l) >= 50 and len(df_r) >= 50:
            try:
                linker.training.estimate_probability_two_random_records_match(
                    [block_on("dob_confirmed", "surname")],
                    recall=0.7,
                )
                est_prior = float(linker._settings_obj._probability_two_random_records_match)
                if 1e-7 <= est_prior <= 0.5:
                    prior_prob = est_prior
            except Exception:
                pass

        # Estimate u probabilities using deterministic random sampling.
        total_possible = len(df_l) * len(df_r)
        sample_pairs = max(100, min(max_u_pairs, total_possible))
        try:
            linker.training.estimate_u_using_random_sampling(
                max_pairs=sample_pairs,
                seed=seed,
            )
        except Exception:
            pass

        # Two-pass EM training over distinct blocking rules.
        em_sessions = 0
        for em_rule in (block_on("dob_confirmed"), block_on("surname", "nat")):
            try:
                linker.training.estimate_parameters_using_expectation_maximisation(em_rule)
                em_sessions += 1
            except Exception:
                pass

        # Guarantee every comparison level has a sensible probability prior even on tiny inputs.
        _apply_safe_fallback_priors(linker)

        preds = linker.inference.predict(threshold_match_probability=float(min_probability))
        pdf = preds.as_pandas_dataframe()
    finally:
        con.close()

    if pdf.empty:
        return SplinkScoringResult(
            candidates=[],
            model_version=SPLINK_MODEL_VERSION,
            splink_version=str(splink.__version__),
            em_sessions_run=em_sessions,
            prior_probability=prior_prob,
            left_rows=len(tm_records),
            right_rows=len(canon_records),
        )

    # Deduplicate & sort deterministically by (tm_id, canon_id)
    # Note: Splink orders link_only output pairs by source_dataset/unique_id alphabetically,
    # so orient left/right explicitly using tm_id_set.
    tm_id_set = {r.unique_id for r in tm_records}
    best_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    level_cols = [c for c in pdf.columns if c.startswith("gamma_")]
    for row in pdf.to_dict(orient="records"):
        id_a = str(row["unique_id_l"])
        id_b = str(row["unique_id_r"])
        if id_a in tm_id_set and id_b not in tm_id_set:
            l_id, r_id = id_a, id_b
        elif id_b in tm_id_set and id_a not in tm_id_set:
            l_id, r_id = id_b, id_a
        else:
            # Skip same-side pairs if any ever appear
            continue
        prob = float(row["match_probability"])
        weight = float(row["match_weight"]) if math.isfinite(float(row["match_weight"])) else 0.0
        key = (l_id, r_id)
        if key not in best_by_pair or prob > best_by_pair[key]["prob"]:
            best_by_pair[key] = {
                "prob": prob,
                "weight": weight,
                "levels": {
                    col: (None if pd.isna(row[col]) else int(row[col]))
                    for col in level_cols
                },
            }

    # Compute deterministic margin_vs_second on both left (TM) and right (canonical) sides.
    probs_by_left: dict[str, list[tuple[float, str]]] = defaultdict(list)
    probs_by_right: dict[str, list[tuple[float, str]]] = defaultdict(list)
    for (l_id, r_id), info in best_by_pair.items():
        probs_by_left[l_id].append((info["prob"], r_id))
        probs_by_right[r_id].append((info["prob"], l_id))

    for lst in probs_by_left.values():
        lst.sort(key=lambda x: (-x[0], x[1]))
    for lst in probs_by_right.values():
        lst.sort(key=lambda x: (-x[0], x[1]))

    candidates: list[SplinkCandidatePair] = []
    for (l_id, r_id) in sorted(best_by_pair):
        info = best_by_pair[(l_id, r_id)]
        p = info["prob"]
        left_rivals = [op for op, oid in probs_by_left[l_id] if oid != r_id]
        right_rivals = [op for op, oid in probs_by_right[r_id] if oid != l_id]
        best_rival = max(
            left_rivals[0] if left_rivals else 0.0,
            right_rivals[0] if right_rivals else 0.0,
        )
        margin = round(max(0.0, p - best_rival), 6)
        candidates.append(
            SplinkCandidatePair(
                tm_unique_id=l_id,
                canon_unique_id=r_id,
                match_probability=round(p, 6),
                match_weight=round(info["weight"], 4),
                margin_vs_second=margin,
                model_version=SPLINK_MODEL_VERSION,
                splink_version=str(splink.__version__),
                comparison_levels=info["levels"],
            )
        )

    return SplinkScoringResult(
        candidates=candidates,
        model_version=SPLINK_MODEL_VERSION,
        splink_version=str(splink.__version__),
        em_sessions_run=em_sessions,
        prior_probability=prior_prob,
        left_rows=len(tm_records),
        right_rows=len(canon_records),
    )
