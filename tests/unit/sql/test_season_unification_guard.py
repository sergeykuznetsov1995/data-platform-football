"""Guard: the slug→year-start season conversion is gone from Gold (#404).

After #404 every Silver/xref table emits the slug ('2425'), so Gold never needs
to convert a slug back to a bigint year-start. The bronze→slug direction
(``format('%02d%02d', …)`` / ``LPAD(CAST(MOD(season,…)))``) is still legitimate in
the handful of Gold facts that read bronze year-start events directly
(fct_match_timeline whoscored branch, dim_manager; the fct_card/fct_goal/
fct_substitution fbref branches were dropped in #448) — so we only forbid the
slug→year idiom, which has no remaining valid use.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

GOLD_DIR = Path(__file__).resolve().parents[3] / "dags" / "sql" / "gold"

# slug→year-start: `2000 + CAST(SUBSTR(season,1,2) AS BIGINT)` (and TRY_CAST/substr
# variants). Whitespace-tolerant, case-insensitive.
_SLUG_TO_YEAR = re.compile(
    r"2000\s*\+\s*(?:CAST|TRY_CAST)\s*\(\s*(?:SUBSTR|substr)\s*\(\s*[a-z0-9_.]*season",
    re.IGNORECASE,
)


def _strip_sql_comments(text: str) -> str:
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.DOTALL)
    text = re.sub(r"--[^\n]*", " ", text)
    return text


@pytest.mark.unit
@pytest.mark.parametrize(
    "sql_path",
    sorted(GOLD_DIR.glob("*.sql")) + sorted(GOLD_DIR.glob("*.sql.j2")),
    ids=lambda p: p.name,
)
def test_no_slug_to_year_conversion_in_gold(sql_path: Path):
    body = _strip_sql_comments(sql_path.read_text(encoding="utf-8"))
    assert not _SLUG_TO_YEAR.search(body), (
        f"{sql_path.name} still converts season slug → year-start "
        "(`2000 + CAST(SUBSTR(season…))`). After #404 season is slug end-to-end; "
        "JOIN/emit it directly."
    )


REPO_ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = REPO_ROOT / "dags" / "sql" / "silver"
XREF_SEASON_SQL_FILES = (
    SILVER_DIR / "xref_team.sql.j2",
    SILVER_DIR / "xref_match.sql",
    SILVER_DIR / "xref_manager.sql.j2",
    SILVER_DIR / "xref_referee.sql.j2",
)


def _single_year_competitions() -> list[str]:
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(
        (REPO_ROOT / "configs" / "medallion" / "competitions.yaml").read_text(
            encoding="utf-8"
        )
    )
    return [
        c["id"]
        for c in doc["competitions"]
        if any(
            s.get("season_format") == "single_year"
            for s in (c.get("seasons") or [])
        )
    ]


@pytest.mark.unit
@pytest.mark.parametrize("sql_path", XREF_SEASON_SQL_FILES, ids=lambda p: p.name)
def test_xref_sql_covers_all_single_year_competitions(sql_path: Path):
    """Every single_year competition in competitions.yaml must be covered by the
    xref season-slug CASE expressions (no hardcoded INT-World Cup-only check)."""
    single_year_ids = _single_year_competitions()
    assert single_year_ids, "expected at least one single_year competition in YAML"

    body = _strip_sql_comments(sql_path.read_text(encoding="utf-8"))
    assert not re.search(
        r"\bleague\s*=\s*'INT-World Cup'", body, re.IGNORECASE
    ), f"{sql_path.name} still hardcodes `league = 'INT-World Cup'`"

    in_blocks = re.findall(
        r"league\s+IN\s*\(([^)]*'INT-World Cup'[^)]*)\)",
        body,
        flags=re.IGNORECASE | re.DOTALL,
    )
    assert in_blocks, (
        f"{sql_path.name} has no `league IN (... 'INT-World Cup' ...)` single_year guard"
    )
    for block in in_blocks:
        for comp_id in single_year_ids:
            assert f"'{comp_id}'" in block, (
                f"{sql_path.name} single_year `league IN (...)` block is missing "
                f"{comp_id!r} from competitions.yaml"
            )


@pytest.mark.unit
def test_xref_player_sql_rejection_pct_guards_zero_denominator():
    body = _strip_sql_comments(
        (SILVER_DIR / "xref_player.sql").read_text(encoding="utf-8")
    )
    assert "NULLIF(COUNT(*), 0)" in body
