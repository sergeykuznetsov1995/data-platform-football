"""Build and estimate a Transfermarkt core scope inventory from promoted registry rows."""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any

if __name__ == "__main__" and not __package__:
    _PROJECT = Path(__file__).resolve().parents[2]
    sys.path[:0] = [str(_PROJECT), str(_PROJECT / "dags")]

from dags.scripts import run_transfermarkt_bronze_cycle as cycle
from dags.scripts import run_transfermarkt_core as core_cli
from dags.scripts import stage_transfermarkt_bronze_cycle as stage
from scrapers.transfermarkt import orchestrator, section_catalog
from scrapers.transfermarkt.registry import deterministic_scope_id


TOP5_COMPETITION_ORDER: tuple[str, ...] = ("GB1", "ES1", "IT1", "L1", "FR1")
_TOP5_RANK: dict[str, int] = {
    code: index for index, code in enumerate(TOP5_COMPETITION_ORDER)
}
ALL_SECTIONS: tuple[str, ...] = (
    "attendance",
    "club_values",
    "rumours",
    "referee_directory",
    "national_participants",
    "current_injury",
)
_ALL_SECTIONS_SET = frozenset(ALL_SECTIONS)
_TM_BASE = orchestrator.TM_BASE


def _required_str(row: Mapping[str, Any], field: str) -> str:
    value = row.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing or invalid required field {field!r}")
    return value.strip()


def _edition_str(row: Mapping[str, Any]) -> str:
    value = row.get("edition_id")
    if isinstance(value, bool) or value is None:
        raise ValueError("Missing or invalid required field 'edition_id'")
    text = str(value).strip()
    if not text.isdecimal():
        raise ValueError(f"Invalid edition_id: {value!r}")
    return text


def _competition_route(row: Mapping[str, Any]) -> str:
    source_url = str(row.get("source_url") or "")
    if "/pokalwettbewerb/" in source_url:
        return "pokalwettbewerb"
    if "/wettbewerb/" in source_url:
        return "wettbewerb"
    competition_type = str(row.get("competition_type") or "").strip().lower()
    if competition_type in {
        "domestic_cup",
        "super_cup",
        "continental_club",
        "international_cup",
        "national_team",
    }:
        return "pokalwettbewerb"
    return "wettbewerb"


def _is_club_league(row: Mapping[str, Any]) -> bool:
    team_type = str(row.get("team_type") or "club").strip().lower()
    return team_type == "club" and _competition_route(row) == "wettbewerb"


def _sort_key(row: Mapping[str, Any]) -> tuple[int, str, str]:
    cid = _required_str(row, "competition_id")
    eid = _edition_str(row)
    return (_TOP5_RANK.get(cid, len(_TOP5_RANK)), cid, eid)


def select_registry_competitions(
    rows: Iterable[Mapping[str, Any]],
    *,
    competitions: Sequence[str] | None = None,
    only_current: bool = True,
) -> list[dict[str, Any]]:
    """Filter promoted competition x edition rows to eligible targets in deterministic order."""
    requested = None
    if competitions is not None:
        cleaned = [str(item).strip() for item in competitions if str(item).strip()]
        if not cleaned:
            raise ValueError("Explicit competitions filter cannot be empty")
        requested = set(cleaned)

    selected: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()
    for raw in rows:
        if not isinstance(raw, Mapping):
            raise ValueError("Registry row must be a JSON object")
        status = str(raw.get("classification_status") or "").strip().lower()
        if status != "eligible":
            continue
        is_current = raw.get("is_current")
        if only_current and is_current is not True:
            continue
        cid = _required_str(raw, "competition_id")
        eid = _edition_str(raw)
        if requested is not None and cid not in requested:
            continue
        key = (cid, eid)
        if key in seen_keys:
            raise ValueError(f"Duplicate registry row for {cid}/{eid}")
        seen_keys.add(key)
        selected.append(dict(raw))

    if requested is not None:
        present = {row["competition_id"] for row in selected}
        missing = sorted(requested - present)
        if missing:
            raise ValueError(
                "Requested eligible competitions missing from registry: "
                + ", ".join(missing)
            )

    selected.sort(key=_sort_key)
    return selected


def _normalize_include_sections(include_sections: Iterable[str]) -> tuple[str, ...]:
    names: list[str] = []
    seen: set[str] = set()
    for raw in include_sections:
        item = str(raw).strip().lower()
        if not item:
            continue
        if item == "all":
            for name in ALL_SECTIONS:
                if name not in seen:
                    seen.add(name)
                    names.append(name)
            continue
        if item not in _ALL_SECTIONS_SET:
            raise ValueError(f"Unknown section name: {item!r}")
        if item not in seen:
            seen.add(item)
            names.append(item)
    return tuple(names)


def build_competition_section_targets(
    row: Mapping[str, Any],
    *,
    include_sections: Iterable[str] = (),
) -> dict[str, list[Any]]:
    """Build section targets compatible with run_transfermarkt_core.section_options."""
    requested = _normalize_include_sections(include_sections)
    if not requested:
        return {}

    cid = _required_str(row, "competition_id")
    slug = _required_str(row, "slug")
    name = _required_str(row, "name")
    eid = _edition_str(row)
    route = _competition_route(row)
    team_type = str(row.get("team_type") or "club").strip().lower()
    club_league = _is_club_league(row)

    sections: dict[str, list[Any]] = {}
    section_targets: list[dict[str, str]] = []

    if "attendance" in requested and club_league:
        sections["attendance_editions"] = [
            {"competition_id": cid, "saison_year": int(eid), "slug": slug}
        ]
    if "club_values" in requested and club_league:
        sections["club_value_targets"] = [{"competition_id": cid, "slug": slug}]
    if "rumours" in requested and club_league:
        sections["rumour_competitions"] = [
            {"competition_id": cid, "name": name, "slug": slug}
        ]
    if "referee_directory" in requested:
        sections["referee_directories"] = [
            {"competition_id": cid, "edition_id": eid, "slug": slug, "route": route}
        ]
    if "national_participants" in requested and team_type == "national_team":
        url = f"{_TM_BASE}/{slug}/teilnehmer/pokalwettbewerb/{cid}/saison_id/{eid}"
        try:
            section_catalog.source_scope(
                "national_tournament_participants",
                url,
                edition_id=eid,
                competition_id=cid,
            )
        except ValueError:
            pass
        else:
            section_targets.append(
                {"endpoint": "national_tournament_participants", "url": url}
            )
    if "current_injury" in requested and club_league:
        url = f"{_TM_BASE}/{slug}/verletztespieler/{route}/{cid}"
        section_catalog.source_scope(
            "current_injury", url, edition_id=eid, competition_id=cid
        )
        section_targets.append({"endpoint": "current_injury", "url": url})

    if section_targets:
        sections["section_targets"] = section_targets

    if sections:
        core_cli.section_options(sections)
    return sections


def _merge_sections(
    auto_sections: Mapping[str, list[Any]] | None,
    extra_sections: Mapping[str, list[Any]] | None,
) -> dict[str, list[Any]]:
    merged: dict[str, list[Any]] = {}
    for source in (auto_sections or {}, extra_sections or {}):
        if not isinstance(source, Mapping):
            raise ValueError("Scope sections must be a JSON object")
        for field, items in source.items():
            if not isinstance(items, list):
                raise ValueError(f"Section field {field!r} must be a list")
            bucket = merged.setdefault(field, [])
            for item in items:
                if item not in bucket:
                    bucket.append(item)
    if merged:
        core_cli.section_options(merged)
    return merged


def build_scope_entry(
    row: Mapping[str, Any],
    *,
    clubs: Sequence[str] = (),
    players: Sequence[str] = (),
    coaches: Sequence[str] = (),
    sections: Mapping[str, list[Any]] | None = None,
) -> dict[str, Any]:
    """Build one validated Transfermarkt core scope dictionary."""
    cid = _required_str(row, "competition_id")
    eid = _edition_str(row)
    season = _required_str(row, "canonical_season")
    scope_id = deterministic_scope_id(cid, eid)

    entry: dict[str, Any] = {
        "scope_id": scope_id,
        "league": cid,
        "season": season,
        "edition_id": eid,
    }
    if clubs:
        entry["clubs"] = list(clubs)
    if players:
        entry["players"] = list(players)
    if coaches:
        entry["coaches"] = list(coaches)
    if sections:
        entry["sections"] = {k: list(v) for k, v in sections.items() if v}
        if not entry["sections"]:
            del entry["sections"]

    if not any(k in entry for k in ("clubs", "players", "coaches", "sections")):
        raise ValueError(f"Scope {scope_id} has no clubs, players, coaches, or sections")

    # Validate single-scope contract eagerly against the core cycle validator.
    cycle.validate_inventory(
        {
            "cycle_id": "inventory-validation",
            "registry_snapshot_id": "inventory-validation",
            "scopes": [entry],
        },
        "inventory-validation",
    )
    return entry


def build_inventory_document(
    scopes: Sequence[Mapping[str, Any]],
    *,
    valid_from: datetime,
    valid_until: datetime,
) -> dict[str, Any]:
    """Assemble and validate a dated registry document accepted by stage_registry."""
    if (
        not isinstance(valid_from, datetime)
        or not isinstance(valid_until, datetime)
        or valid_from.utcoffset() is None
        or valid_until.utcoffset() is None
        or valid_from >= valid_until
    ):
        raise ValueError("Inventory validity requires an ordered, timezone-aware window")
    if not scopes:
        raise ValueError("Inventory must contain at least one scope")

    scope_list = [dict(scope) for scope in scopes]
    cycle.validate_inventory(
        {
            "cycle_id": "inventory-validation",
            "registry_snapshot_id": "inventory-validation",
            "scopes": scope_list,
        },
        "inventory-validation",
    )
    return {
        "valid_from": valid_from.isoformat(),
        "valid_until": valid_until.isoformat(),
        "scopes": scope_list,
    }


def estimate_inventory_requests(document: Mapping[str, Any]) -> dict[str, Any]:
    """Compute exact planned source URL counts per scope without any network I/O."""
    if not isinstance(document, Mapping) or set(document.keys()) != {
        "valid_from",
        "valid_until",
        "scopes",
    }:
        raise ValueError("Invalid Transfermarkt inventory document fields")
    try:
        first = datetime.fromisoformat(str(document["valid_from"]))
        last = datetime.fromisoformat(str(document["valid_until"]))
    except (TypeError, ValueError) as exc:
        raise ValueError("Invalid inventory validity timestamps") from exc
    if first.utcoffset() is None or last.utcoffset() is None or first >= last:
        raise ValueError("Inventory validity requires an ordered, timezone-aware window")

    _universe, plans = cycle.validate_inventory(
        {
            "cycle_id": "inventory-estimate",
            "registry_snapshot_id": "inventory-estimate",
            "scopes": document["scopes"],
        },
        "inventory-estimate",
    )
    by_scope = {plan.scope_id: len(orchestrator.planned_urls(plan)) for plan in plans}
    return {
        "scopes": len(plans),
        "total_planned_urls": sum(by_scope.values()),
        "by_scope": by_scope,
    }


def _load_registry_rows_from_trino(
    *, registry_snapshot_id: str | None = None, only_current: bool = True
) -> list[dict[str, Any]]:
    from dags.utils.transfermarkt_native_v2 import connect
    from dags.utils.transfermarkt_scope_planner import build_promoted_registry_query

    sql = build_promoted_registry_query(
        registry_snapshot_id=registry_snapshot_id,
        current_only=only_current,
    )
    connection = connect()
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(sql)
            columns = [
                str(getattr(item, "name", None) or item[0])
                for item in (cursor.description or ())
            ]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
        finally:
            cursor.close()
    finally:
        connection.close()


def _load_json_file(path: Path) -> Any:
    return cycle.read_input_json(path.read_bytes())


def _lookup_objects(
    objects_map: Mapping[str, Any], *, competition_id: str, scope_id: str
) -> dict[str, Any]:
    if scope_id in objects_map:
        entry = objects_map[scope_id]
    elif competition_id in objects_map:
        entry = objects_map[competition_id]
    else:
        return {}
    if not isinstance(entry, Mapping):
        raise ValueError(f"Objects entry for {scope_id!r} must be a JSON object")
    unknown = set(entry) - {"clubs", "players", "coaches", "sections"}
    if unknown:
        raise ValueError(
            f"Unknown fields in objects entry for {scope_id!r}: {sorted(unknown)}"
        )
    return dict(entry)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.close(descriptor)
        except OSError:
            pass
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _parse_csv(value: str | None) -> list[str]:
    if not value:
        return []
    return [part.strip() for part in value.split(",") if part.strip()]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    build = subparsers.add_parser(
        "build", help="build a validated Transfermarkt core inventory JSON"
    )
    source = build.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--registry-json",
        type=Path,
        help="local JSON array of promoted competition x edition rows",
    )
    source.add_argument(
        "--from-trino",
        action="store_true",
        help="read promoted canonical registry rows from Trino (read-only)",
    )
    build.add_argument(
        "--registry-snapshot-id",
        help="optional pinned promoted snapshot id when using --from-trino",
    )
    build.add_argument(
        "--objects-json",
        type=Path,
        help="optional JSON object mapping scope_id or competition_id -> {clubs, players, coaches, sections}",
    )
    build.add_argument(
        "--competitions",
        help="optional comma-separated list of competition_ids (e.g. GB1,ES1,IT1,L1,FR1)",
    )
    build.add_argument(
        "--include-sections",
        help="comma-separated sections to auto-populate (or 'all')",
    )
    build.add_argument(
        "--include-non-current",
        action="store_true",
        help="include non-current editions from the registry rows",
    )
    build.add_argument(
        "--valid-from",
        help="ISO-8601 timestamp with timezone (default: current UTC time)",
    )
    validity_end = build.add_mutually_exclusive_group()
    validity_end.add_argument(
        "--valid-until",
        help="ISO-8601 timestamp with timezone",
    )
    validity_end.add_argument(
        "--valid-days",
        type=int,
        default=30,
        help="validity duration in days when --valid-until is omitted (default: 30)",
    )
    build.add_argument(
        "--output",
        type=Path,
        required=True,
        help="output path for canonical inventory JSON",
    )
    build.add_argument(
        "--stage-root",
        type=Path,
        help="optional Transfermarkt core state root to stage registry/<sha256>.json",
    )

    estimate = subparsers.add_parser(
        "estimate", help="validate an inventory JSON and report planned URL counts"
    )
    estimate.add_argument(
        "--inventory", type=Path, required=True, help="inventory JSON file path"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "estimate":
            document = _load_json_file(args.inventory)
            summary = estimate_inventory_requests(document)
            print(json.dumps(summary, sort_keys=True))
            return 0

        only_current = not args.include_non_current
        if args.registry_json is not None:
            raw_rows = _load_json_file(args.registry_json)
            if not isinstance(raw_rows, list):
                raise ValueError("--registry-json must contain a JSON array of rows")
        else:
            raw_rows = _load_registry_rows_from_trino(
                registry_snapshot_id=args.registry_snapshot_id,
                only_current=only_current,
            )

        objects_map: Mapping[str, Any] = {}
        if args.objects_json is not None:
            loaded_objects = _load_json_file(args.objects_json)
            if not isinstance(loaded_objects, Mapping):
                raise ValueError("--objects-json must contain a JSON object")
            objects_map = loaded_objects

        competitions_filter = _parse_csv(args.competitions) if args.competitions else None
        include_sections = _parse_csv(args.include_sections)
        selected_rows = select_registry_competitions(
            raw_rows,
            competitions=competitions_filter,
            only_current=only_current,
        )

        scopes: list[dict[str, Any]] = []
        for row in selected_rows:
            cid = _required_str(row, "competition_id")
            eid = _edition_str(row)
            scope_id = deterministic_scope_id(cid, eid)
            obj = _lookup_objects(objects_map, competition_id=cid, scope_id=scope_id)
            auto_sections = build_competition_section_targets(
                row, include_sections=include_sections
            )
            merged_sections = _merge_sections(auto_sections, obj.get("sections"))
            scopes.append(
                build_scope_entry(
                    row,
                    clubs=obj.get("clubs", ()),
                    players=obj.get("players", ()),
                    coaches=obj.get("coaches", ()),
                    sections=merged_sections or None,
                )
            )

        valid_from = (
            datetime.fromisoformat(args.valid_from)
            if args.valid_from
            else datetime.now(timezone.utc).replace(microsecond=0)
        )
        if args.valid_until:
            valid_until = datetime.fromisoformat(args.valid_until)
        else:
            if args.valid_days <= 0:
                raise ValueError("--valid-days must be positive")
            valid_until = valid_from + timedelta(days=args.valid_days)

        document = build_inventory_document(
            scopes, valid_from=valid_from, valid_until=valid_until
        )
        canonical_bytes = (
            json.dumps(
                document,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            + b"\n"
        )
        _atomic_write_bytes(args.output, canonical_bytes)
        digest = hashlib.sha256(canonical_bytes).hexdigest()

        result: dict[str, Any] = {
            "output": str(args.output),
            "sha256": digest,
            "estimate": estimate_inventory_requests(document),
        }
        if args.stage_root is not None:
            staged_path = stage.stage_registry(args.stage_root, args.output)
            result["staged_path"] = str(staged_path)

        print(json.dumps(result, sort_keys=True))
        return 0
    except (OSError, KeyError, TypeError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
