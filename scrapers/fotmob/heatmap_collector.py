"""Immutable contract for the bounded automated missing-heatmap collector."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from datetime import time, timedelta
from typing import Any


HEATMAP_COLLECTOR_MODE = "heatmaps"
HEATMAP_COLLECTOR_PROFILE = "missing_finished_match_heatmaps_v1"
HEATMAP_COLLECTOR_ENTITIES = ("heatmaps",)
HEATMAP_COLLECTOR_DEADLINE = time(19, 15)
HEATMAP_COLLECTOR_RETRY_COOLDOWN = timedelta(hours=24)
HEATMAP_COLLECTOR_MATCH_LIMIT = 1_800
HEATMAP_COLLECTOR_MAX_REQUESTS = 3_000
HEATMAP_COLLECTOR_MAX_DIRECT_MIB = 256
HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE = 30


def normalize_heatmap_collector_matches(
    matches: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, Any], ...]:
    """Validate and canonicalize matches while preserving priority order."""

    normalized: list[dict[str, Any]] = []
    seen_match_ids: set[int] = set()
    for item in matches:
        if not isinstance(item, Mapping):
            raise ValueError("heatmap collector entries must be mappings")
        match_id = item.get("match_id")
        competition_id = item.get("competition_id")
        season_key = item.get("source_season_key")
        if type(match_id) is not int or match_id < 1:
            raise ValueError("heatmap collector match_id must be a positive integer")
        if type(competition_id) is not int or competition_id < 1:
            raise ValueError(
                "heatmap collector competition_id must be a positive integer"
            )
        if not isinstance(season_key, str) or not season_key or season_key != season_key.strip():
            raise ValueError(
                "heatmap collector source_season_key must be a non-empty trimmed string"
            )
        if match_id in seen_match_ids:
            raise ValueError("heatmap collector match IDs must be unique")
        seen_match_ids.add(match_id)
        normalized.append(
            {
                "match_id": match_id,
                "competition_id": competition_id,
                "source_season_key": season_key,
            }
        )
    return tuple(normalized)


def heatmap_collector_matches_sha256(matches: Iterable[Mapping[str, Any]]) -> str:
    normalized = normalize_heatmap_collector_matches(matches)
    material = (
        (
            "\n".join(
                f"{item['match_id']}\t{item['competition_id']}\t{item['source_season_key']}"
                for item in normalized
            )
            + "\n"
        ).encode("utf-8")
        if normalized
        else b""
    )
    return hashlib.sha256(material).hexdigest()


def heatmap_collector_plan_signature(matches: Iterable[Mapping[str, Any]]) -> str:
    normalized = normalize_heatmap_collector_matches(matches)
    material = json.dumps(
        {
            "entities": list(HEATMAP_COLLECTOR_ENTITIES),
            "match_count": len(normalized),
            "matches_sha256": heatmap_collector_matches_sha256(normalized),
            "profile": HEATMAP_COLLECTOR_PROFILE,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return "fmplan1-" + hashlib.sha256(material).hexdigest()


__all__ = [
    "HEATMAP_COLLECTOR_DEADLINE",
    "HEATMAP_COLLECTOR_ENTITIES",
    "HEATMAP_COLLECTOR_MATCH_LIMIT",
    "HEATMAP_COLLECTOR_MAX_DIRECT_MIB",
    "HEATMAP_COLLECTOR_MAX_REQUESTS",
    "HEATMAP_COLLECTOR_MODE",
    "HEATMAP_COLLECTOR_PROFILE",
    "HEATMAP_COLLECTOR_REQUESTS_PER_MINUTE",
    "HEATMAP_COLLECTOR_RETRY_COOLDOWN",
    "heatmap_collector_matches_sha256",
    "heatmap_collector_plan_signature",
    "normalize_heatmap_collector_matches",
]
