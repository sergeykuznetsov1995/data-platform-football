"""Contract test: 100% of Silver columns read by identity and external keys match core_schema.yaml."""

from __future__ import annotations

from pathlib import Path

import yaml

from identity.contracts import load_source_key_inventory

REPO_ROOT = Path(__file__).resolve().parents[3]
EXPECTED_SOURCES = (
    "clubelo",
    "espn",
    "fbref",
    "fotmob",
    "sofascore",
    "transfermarkt",
    "whoscored",
)


def _norm_type(t: str) -> str:
    return " ".join(str(t).strip().upper().split())


def _load_core_schemas() -> dict[str, dict[str, dict[str, str]]]:
    result: dict[str, dict[str, dict[str, str]]] = {}
    for src in EXPECTED_SOURCES:
        path = REPO_ROOT / "configs" / "medallion" / f"{src}_silver" / "core_schema.yaml"
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        tables: dict[str, dict[str, str]] = {}
        for tname, tdef in (data.get("tables") or {}).items():
            cols = tdef.get("columns") or {}
            if isinstance(cols, dict):
                tables[tname] = {
                    cname: _norm_type(cmeta["type"] if isinstance(cmeta, dict) else cmeta)
                    for cname, cmeta in cols.items()
                }
            else:
                tables[tname] = {
                    c["name"]: _norm_type(c["type"]) for c in cols
                }
        result[src] = tables
    return result


def test_inventory_covers_all_seven_silver_cores():
    inv = load_source_key_inventory()
    assert tuple(sorted(inv["sources"])) == EXPECTED_SOURCES
    assert inv["composite_key_tuple"] == [
        "source_system",
        "source_id_type",
        "source_scope",
        "source_id",
    ]
    present_sources = {k["source_system"] for k in inv["keys"]}
    assert tuple(sorted(present_sources)) == EXPECTED_SOURCES


def test_all_cataloged_keys_exist_with_matching_types():
    inv = load_source_key_inventory()
    core_schemas = _load_core_schemas()
    for entry in inv["keys"]:
        src = entry["source_system"]
        tbl = entry["silver_table"]
        col = entry["source_id_column"]
        expected_type = _norm_type(entry["column_type"])
        assert src in core_schemas, f"Unknown source {src}"
        assert tbl in core_schemas[src], f"Unknown table {src}.{tbl}"
        assert col in core_schemas[src][tbl], f"Missing column {src}.{tbl}.{col}"
        assert core_schemas[src][tbl][col] == expected_type, (
            f"Type drift for {src}.{tbl}.{col}: "
            f"contract={expected_type}, core_schema={core_schemas[src][tbl][col]}"
        )
        for field in ("source_system", "source_id_type", "source_scope", "source_id_column"):
            assert entry.get(field), f"Empty {field} in key entry {entry}"


def test_silver_column_contract_matches_core_schemas():
    inv = load_source_key_inventory()
    core_schemas = _load_core_schemas()
    contract = inv["silver_column_contract"]
    assert tuple(sorted(contract.keys())) == EXPECTED_SOURCES
    for src, tables in contract.items():
        assert tables, f"No contracted tables for {src}"
        for tbl, cols in tables.items():
            assert tbl in core_schemas[src], f"Missing contracted table {src}.{tbl}"
            actual = core_schemas[src][tbl]
            for col, expected_type in cols.items():
                assert col in actual, f"Missing contracted column {src}.{tbl}.{col}"
                assert actual[col] == _norm_type(expected_type), (
                    f"Type drift on {src}.{tbl}.{col}: "
                    f"contract={expected_type}, actual={actual[col]}"
                )


def test_fotmob_opta_and_whoscored_player_id_marked_incompatible():
    inv = load_source_key_inventory()
    pairs = {(item["left"], item["right"]) for item in inv["incompatible_namespaces"]}
    assert ("fotmob.opta_id", "whoscored.player_id") in pairs
