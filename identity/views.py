"""Loader and verifier for light Trino service views (identity.current_*) and verification views (P4b #2888)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
TRINO_VIEWS_SQL_PATH = REPO_ROOT / "configs" / "identity" / "ddl" / "trino_views.sql"

TRINO_CURRENT_VIEWS: tuple[str, ...] = (
    "current_manifest",
    "current_entity",
    "current_source_ref",
    "current_source_ref_strict",
    "current_player",
    "current_club",
    "current_team",
    "current_competition",
    "current_season",
    "current_season_phase",
    "current_match",
    "current_referee",
    "current_manager",
    "current_venue",
)

TRINO_VERIFICATION_VIEWS: tuple[str, ...] = (
    "v_player_cross_source",
    "v_match_cross_source",
)

ALL_TRINO_VIEWS: tuple[str, ...] = TRINO_CURRENT_VIEWS + TRINO_VERIFICATION_VIEWS


def render_trino_views_sql(*, schema_prefix: str = "iceberg.identity.") -> str:
    """Render configs/identity/ddl/trino_views.sql for Trino or local DuckDB execution."""
    template = TRINO_VIEWS_SQL_PATH.read_text(encoding="utf-8")
    return template.replace("{schema_prefix}", schema_prefix)


def apply_trino_views_duckdb(con: duckdb.DuckDBPyConnection) -> None:
    """Execute all current_* and verification views in DuckDB (schema_prefix='')."""
    sql = render_trino_views_sql(schema_prefix="")
    con.execute(sql)


def verify_trino_views_invariants(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Verify 1 external key -> 1 live entity, 0 merged/split leaks, and 0 view duplicates."""
    duplicate_source_refs = int(
        con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT source_system, source_id_type, source_scope, source_id, COUNT(*) AS n
                FROM current_source_ref
                GROUP BY 1, 2, 3, 4
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )
    non_live_in_current_entity = int(
        con.execute(
            """
            SELECT COUNT(*) FROM current_entity
            WHERE status NOT IN ('active', 'provisional')
            """
        ).fetchone()[0]
    )
    non_live_in_source_ref = int(
        con.execute(
            """
            SELECT COUNT(*)
            FROM current_source_ref AS s
            LEFT JOIN entity AS e ON e.entity_id = s.entity_id
            WHERE e.entity_id IS NULL OR e.status NOT IN ('active', 'provisional')
            """
        ).fetchone()[0]
    )
    strict_leaks = int(
        con.execute(
            """
            SELECT COUNT(*) FROM current_source_ref_strict
            WHERE confidence_tier NOT IN ('A', 'B')
            """
        ).fetchone()[0]
    )
    dup_players = int(
        con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT player_entity_id, COUNT(*) AS n
                FROM v_player_cross_source
                GROUP BY 1
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )
    dup_matches = int(
        con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT match_entity_id, COUNT(*) AS n
                FROM v_match_cross_source
                GROUP BY 1
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )

    counts = {
        "current_entity": int(con.execute("SELECT COUNT(*) FROM current_entity").fetchone()[0]),
        "current_source_ref": int(con.execute("SELECT COUNT(*) FROM current_source_ref").fetchone()[0]),
        "current_source_ref_strict": int(con.execute("SELECT COUNT(*) FROM current_source_ref_strict").fetchone()[0]),
        "v_player_cross_source": int(con.execute("SELECT COUNT(*) FROM v_player_cross_source").fetchone()[0]),
        "v_match_cross_source": int(con.execute("SELECT COUNT(*) FROM v_match_cross_source").fetchone()[0]),
    }

    return {
        "duplicate_source_refs": duplicate_source_refs,
        "non_live_in_current_entity": non_live_in_current_entity,
        "non_live_in_source_ref": non_live_in_source_ref,
        "strict_leaks": strict_leaks,
        "duplicate_players_in_view": dup_players,
        "duplicate_matches_in_view": dup_matches,
        "counts": counts,
        "all_ok": (
            duplicate_source_refs == 0
            and non_live_in_current_entity == 0
            and non_live_in_source_ref == 0
            and strict_leaks == 0
            and dup_players == 0
            and dup_matches == 0
        ),
    }
