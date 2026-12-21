"""Pure domain contracts, per-match raw bundler, and replay parser for SofaScore heatmaps."""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import AbstractSet, Any, Mapping, Optional, Sequence

import pyarrow as pa

from scrapers.base.safe_raw import validate_path_segment
from scrapers.sofascore.partition_keys import canonical_league
from scrapers.sofascore.raw_store import PayloadTarget

HEATMAP_BRONZE_TABLE = "sofascore_player_heatmaps"
HEATMAP_PARSER_VERSION = "sofascore-heatmap-v1"
HEATMAP_BUNDLE_SCHEMA_VERSION = 1
HEATMAP_BUNDLE_ENDPOINT = "player_heatmaps_bundle"
HEATMAP_COORDINATE_SYSTEM = "sofascore_pitch_0_100"
DEFAULT_MIN_MATCH_AGE_HOURS = 18
DEFAULT_HEATMAP_IMPERSONATE = "safari184"
DEFAULT_HEATMAP_HOST = "https://www.sofascore.com"
DEFAULT_FRESH_SEASONS: frozenset[str] = frozenset({"2627", "2026"})
HEATMAP_NATURAL_KEYS = ("league", "season", "match_id", "player_id")
HEATMAP_PARTITION_COLS = ("league", "season")

_POSITIVE_INT_RE = re.compile(r"^[1-9][0-9]*$")

HEATMAP_BRONZE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("league", pa.string(), nullable=True),
        pa.field("season", pa.string(), nullable=True),
        pa.field("source_tournament_id", pa.string(), nullable=True),
        pa.field("source_season_id", pa.string(), nullable=True),
        pa.field("match_id", pa.string(), nullable=True),
        pa.field("player_id", pa.string(), nullable=True),
        pa.field("status", pa.string(), nullable=True),
        pa.field("http_status", pa.int64(), nullable=True),
        pa.field("point_count", pa.int64(), nullable=True),
        pa.field("points_json", pa.string(), nullable=True),
        pa.field("x_min", pa.float64(), nullable=True),
        pa.field("x_max", pa.float64(), nullable=True),
        pa.field("x_mean", pa.float64(), nullable=True),
        pa.field("y_min", pa.float64(), nullable=True),
        pa.field("y_max", pa.float64(), nullable=True),
        pa.field("y_mean", pa.float64(), nullable=True),
        pa.field("coordinate_system", pa.string(), nullable=True),
        pa.field("parser_version", pa.string(), nullable=True),
        pa.field("raw_content_hash", pa.string(), nullable=True),
        pa.field("bundle_content_hash", pa.string(), nullable=True),
        pa.field("raw_blob_key", pa.string(), nullable=True),
        pa.field("fetched_at", pa.string(), nullable=True),
        pa.field("_source", pa.string(), nullable=True),
        pa.field("_entity_type", pa.string(), nullable=True),
        pa.field("_batch_id", pa.string(), nullable=True),
        pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=True),
    ]
)


def validate_positive_decimal_id(value: object, *, name: str) -> str:
    """Validate and normalize a positive integer identifier as a safe string."""
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a positive integer string, got bool")
    if isinstance(value, int):
        if value <= 0:
            raise ValueError(f"{name} must be positive, got {value}")
        text = str(value)
    elif isinstance(value, str):
        text = validate_path_segment(value, name=name)
    else:
        raise ValueError(f"{name} must be a positive integer string, got {type(value).__name__}")
    if _POSITIVE_INT_RE.fullmatch(text) is None:
        raise ValueError(f"{name} must be a positive decimal ID without leading zeros, got {text!r}")
    return text


def validate_canonical_league(league: object) -> str:
    """Validate that *league* is a canonical SofaScore ``SS-<id>`` key."""
    if not isinstance(league, str) or not league.startswith("SS-"):
        raise ValueError(f"league must be a canonical SS-<id> key, got {league!r}")
    return canonical_league(league, {})


def validate_season_key(season: object) -> str:
    """Validate a non-empty season partition segment."""
    if isinstance(season, int) and not isinstance(season, bool):
        text = str(season)
    elif isinstance(season, str):
        text = season
    else:
        raise ValueError(f"season must be a string, got {type(season).__name__}")
    return validate_path_segment(text, name="season")


def heatmap_request_path(match_id: object, player_id: object) -> str:
    """Return the exact SofaScore relative API path for one match-player heatmap."""
    mid = validate_positive_decimal_id(match_id, name="match_id")
    pid = validate_positive_decimal_id(player_id, name="player_id")
    return f"/api/v1/event/{mid}/player/{pid}/heatmap"


@dataclass(frozen=True)
class HeatmapCandidate:
    """Candidate match-player pair eligible for heatmap collection."""

    league: str
    season: str
    source_tournament_id: str
    source_season_id: str
    match_id: str
    player_id: str
    match_start_ts: Optional[int] = None
    touches: Optional[float] = None
    minutes_played: Optional[float] = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "league", validate_canonical_league(self.league))
        object.__setattr__(self, "season", validate_season_key(self.season))
        object.__setattr__(
            self,
            "source_tournament_id",
            validate_positive_decimal_id(self.source_tournament_id, name="source_tournament_id"),
        )
        object.__setattr__(
            self,
            "source_season_id",
            validate_positive_decimal_id(self.source_season_id, name="source_season_id"),
        )
        object.__setattr__(
            self,
            "match_id",
            validate_positive_decimal_id(self.match_id, name="match_id"),
        )
        object.__setattr__(
            self,
            "player_id",
            validate_positive_decimal_id(self.player_id, name="player_id"),
        )
        if self.match_start_ts is not None:
            if isinstance(self.match_start_ts, bool):
                raise ValueError("match_start_ts must not be a bool")
            object.__setattr__(self, "match_start_ts", int(self.match_start_ts))
        for field_name in ("touches", "minutes_played"):
            val = getattr(self, field_name)
            if val is not None:
                if isinstance(val, bool):
                    raise ValueError(f"{field_name} must not be a bool")
                object.__setattr__(self, field_name, float(val))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "HeatmapCandidate":
        raw_touches = raw.get("touches")
        raw_minutes = raw.get("minutes_played")
        raw_start = raw.get("match_start_ts")
        if isinstance(raw_start, bool):
            raise ValueError("match_start_ts must not be a bool")
        if isinstance(raw_touches, bool):
            raise ValueError("touches must not be a bool")
        if isinstance(raw_minutes, bool):
            raise ValueError("minutes_played must not be a bool")
        return cls(
            league=raw["league"],
            season=raw["season"],
            source_tournament_id=raw["source_tournament_id"],
            source_season_id=raw["source_season_id"],
            match_id=raw["match_id"],
            player_id=raw["player_id"],
            match_start_ts=None if raw_start is None else int(raw_start),
            touches=None if raw_touches is None else float(raw_touches),
            minutes_played=None if raw_minutes is None else float(raw_minutes),
        )


@dataclass(frozen=True)
class MatchHeatmapPlan:
    """Immutable per-match collection plan containing all target player IDs."""

    league: str
    season: str
    source_tournament_id: str
    source_season_id: str
    match_id: str
    player_ids: tuple[str, ...]
    match_start_ts: Optional[int] = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "league", validate_canonical_league(self.league))
        object.__setattr__(self, "season", validate_season_key(self.season))
        object.__setattr__(
            self,
            "source_tournament_id",
            validate_positive_decimal_id(self.source_tournament_id, name="source_tournament_id"),
        )
        object.__setattr__(
            self,
            "source_season_id",
            validate_positive_decimal_id(self.source_season_id, name="source_season_id"),
        )
        object.__setattr__(
            self,
            "match_id",
            validate_positive_decimal_id(self.match_id, name="match_id"),
        )
        if not self.player_ids:
            raise ValueError("MatchHeatmapPlan requires at least one player_id")
        normalized = tuple(
            sorted(
                {
                    validate_positive_decimal_id(pid, name="player_id")
                    for pid in self.player_ids
                },
                key=int,
            )
        )
        object.__setattr__(self, "player_ids", normalized)
        if self.match_start_ts is not None:
            if isinstance(self.match_start_ts, bool):
                raise ValueError("match_start_ts must not be a bool")
            object.__setattr__(self, "match_start_ts", int(self.match_start_ts))

    def to_dict(self) -> dict[str, Any]:
        return {
            "league": self.league,
            "season": self.season,
            "source_tournament_id": self.source_tournament_id,
            "source_season_id": self.source_season_id,
            "match_id": self.match_id,
            "player_ids": list(self.player_ids),
            "match_start_ts": self.match_start_ts,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "MatchHeatmapPlan":
        return cls(
            league=payload["league"],
            season=payload["season"],
            source_tournament_id=payload["source_tournament_id"],
            source_season_id=payload["source_season_id"],
            match_id=payload["match_id"],
            player_ids=tuple(payload["player_ids"]),
            match_start_ts=payload.get("match_start_ts"),
        )


@dataclass(frozen=True)
class PlayerFetchOutcome:
    """Terminal HTTP observation for one match-player heatmap request."""

    match_id: str
    player_id: str
    http_status: int
    raw_body: Optional[bytes]
    fetched_at: str
    request_path: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "match_id",
            validate_positive_decimal_id(self.match_id, name="match_id"),
        )
        object.__setattr__(
            self,
            "player_id",
            validate_positive_decimal_id(self.player_id, name="player_id"),
        )
        if isinstance(self.http_status, bool) or self.http_status not in (200, 404):
            raise ValueError(f"Terminal heatmap http_status must be 200 or 404, got {self.http_status!r}")
        if self.http_status == 200:
            if not isinstance(self.raw_body, bytes) or not self.raw_body:
                raise ValueError("HTTP 200 heatmap outcome requires non-empty raw_body bytes")
        elif self.raw_body is not None:
            raise ValueError("HTTP 404 heatmap outcome must have raw_body=None")
        if not isinstance(self.fetched_at, str) or not self.fetched_at.strip():
            raise ValueError("fetched_at must be a non-empty ISO timestamp string")
        expected_path = heatmap_request_path(self.match_id, self.player_id)
        if self.request_path != expected_path:
            raise ValueError(f"request_path {self.request_path!r} != {expected_path!r}")


@dataclass(frozen=True)
class ParsedPlayerHeatmap:
    """Validated numeric coordinates and summary metrics from one heatmap payload."""

    point_count: int
    points_json: str
    x_min: Optional[float]
    x_max: Optional[float]
    x_mean: Optional[float]
    y_min: Optional[float]
    y_max: Optional[float]
    y_mean: Optional[float]


def _coerce_candidate(item: HeatmapCandidate | Mapping[str, Any]) -> HeatmapCandidate:
    if isinstance(item, HeatmapCandidate):
        return item
    if isinstance(item, Mapping):
        return HeatmapCandidate.from_mapping(item)
    raise TypeError(f"Expected HeatmapCandidate or Mapping, got {type(item).__name__}")


def build_match_plans(
    candidates: Sequence[HeatmapCandidate | Mapping[str, Any]],
    *,
    already_done_matches: AbstractSet[str] = frozenset(),
    now_ts: Optional[float] = None,
    min_match_age_hours: float = DEFAULT_MIN_MATCH_AGE_HOURS,
    require_touches_gt_zero: bool = True,
    fresh_seasons: AbstractSet[str] = DEFAULT_FRESH_SEASONS,
    max_matches: Optional[int] = None,
) -> list[MatchHeatmapPlan]:
    """Group, filter, deduplicate, and prioritize match-level heatmap plans."""
    if (
        isinstance(min_match_age_hours, bool)
        or not math.isfinite(float(min_match_age_hours))
        or min_match_age_hours < 0
    ):
        raise ValueError("min_match_age_hours must be finite and non-negative")
    if max_matches is not None and (isinstance(max_matches, bool) or max_matches < 0):
        raise ValueError("max_matches must be non-negative when provided")

    effective_now = float(time.time() if now_ts is None else now_ts)
    min_age_seconds = float(min_match_age_hours) * 3600.0
    done_ids = {str(mid).strip() for mid in already_done_matches if str(mid).strip()}

    grouped: dict[str, dict[str, Any]] = {}
    for raw_item in candidates:
        cand = _coerce_candidate(raw_item)
        if cand.match_id in done_ids:
            continue
        if cand.match_start_ts is not None and (effective_now - cand.match_start_ts) < min_age_seconds:
            continue
        if require_touches_gt_zero:
            if cand.touches is None or not math.isfinite(cand.touches) or cand.touches <= 0:
                continue

        entry = grouped.get(cand.match_id)
        if entry is None:
            grouped[cand.match_id] = {
                "league": cand.league,
                "season": cand.season,
                "source_tournament_id": cand.source_tournament_id,
                "source_season_id": cand.source_season_id,
                "match_id": cand.match_id,
                "match_start_ts": cand.match_start_ts,
                "player_ids": {cand.player_id},
            }
        else:
            if (
                entry["league"] != cand.league
                or entry["season"] != cand.season
                or entry["source_tournament_id"] != cand.source_tournament_id
                or entry["source_season_id"] != cand.source_season_id
            ):
                raise ValueError(f"Conflicting match scope metadata for match_id={cand.match_id}")
            if entry["match_start_ts"] is None and cand.match_start_ts is not None:
                entry["match_start_ts"] = cand.match_start_ts
            entry["player_ids"].add(cand.player_id)

    plans = [
        MatchHeatmapPlan(
            league=info["league"],
            season=info["season"],
            source_tournament_id=info["source_tournament_id"],
            source_season_id=info["source_season_id"],
            match_id=info["match_id"],
            player_ids=tuple(info["player_ids"]),
            match_start_ts=info["match_start_ts"],
        )
        for info in grouped.values()
    ]

    plans.sort(
        key=lambda p: (
            0 if p.season in fresh_seasons else 1,
            0 if p.match_start_ts is not None else 1,
            -(p.match_start_ts or 0),
            -int(p.match_id),
        )
    )
    if max_matches is not None:
        return plans[:max_matches]
    return plans


def _is_challenge_payload(obj: Mapping[str, Any]) -> bool:
    err = obj.get("error")
    return isinstance(err, dict) and err.get("reason") == "challenge"


def _validate_coord(value: Any, *, axis: str, index: int) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"heatmap[{index}].{axis} must be numeric, got {type(value).__name__}")
    if not math.isfinite(float(value)):
        raise ValueError(f"heatmap[{index}].{axis} must be finite")
    return value


def parse_player_heatmap_body(body: bytes) -> ParsedPlayerHeatmap:
    """Parse exact SofaScore player heatmap HTTP JSON bytes into validated metrics."""
    if not isinstance(body, (bytes, bytearray)):
        raise TypeError("body must be bytes")
    try:
        payload = json.loads(bytes(body).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid UTF-8 JSON heatmap payload") from exc
    if not isinstance(payload, dict):
        raise ValueError("Heatmap payload root must be a JSON object")
    if _is_challenge_payload(payload):
        raise ValueError("Refusing SofaScore challenge payload as heatmap data")
    raw_points = payload.get("heatmap")
    if not isinstance(raw_points, list):
        raise ValueError("Heatmap payload missing list 'heatmap' field")

    clean_points: list[dict[str, int | float]] = []
    xs: list[float] = []
    ys: list[float] = []
    for idx, pt in enumerate(raw_points):
        if not isinstance(pt, Mapping):
            raise ValueError(f"heatmap[{idx}] must be an object")
        x_val = _validate_coord(pt.get("x"), axis="x", index=idx)
        y_val = _validate_coord(pt.get("y"), axis="y", index=idx)
        clean_points.append({"x": x_val, "y": y_val})
        xs.append(float(x_val))
        ys.append(float(y_val))

    count = len(clean_points)
    points_json = json.dumps(clean_points, separators=(",", ":"), allow_nan=False)
    if count == 0:
        return ParsedPlayerHeatmap(
            point_count=0,
            points_json=points_json,
            x_min=None,
            x_max=None,
            x_mean=None,
            y_min=None,
            y_max=None,
            y_mean=None,
        )

    return ParsedPlayerHeatmap(
        point_count=count,
        points_json=points_json,
        x_min=min(xs),
        x_max=max(xs),
        x_mean=sum(xs) / count,
        y_min=min(ys),
        y_max=max(ys),
        y_mean=sum(ys) / count,
    )


def match_bundle_target(plan: MatchHeatmapPlan, *, freshness_key: str = "final") -> PayloadTarget:
    """Build the RawPayloadStore target identity for a match-level heatmap bundle."""
    return PayloadTarget(
        source_tournament_id=plan.source_tournament_id,
        source_season_id=plan.source_season_id,
        target_type="match",
        target_id=plan.match_id,
        endpoint=HEATMAP_BUNDLE_ENDPOINT,
        freshness_key=freshness_key,
    )


def build_match_bundle_bytes(
    plan: MatchHeatmapPlan,
    outcomes: Sequence[PlayerFetchOutcome],
) -> bytes:
    """Pack all terminal per-player HTTP responses for one match into one raw JSON bundle."""
    by_player: dict[str, PlayerFetchOutcome] = {}
    for outcome in outcomes:
        if outcome.match_id != plan.match_id:
            raise ValueError(
                f"Outcome match_id={outcome.match_id} does not match plan match_id={plan.match_id}"
            )
        if outcome.player_id in by_player:
            raise ValueError(f"Duplicate outcome for player_id={outcome.player_id}")
        by_player[outcome.player_id] = outcome

    expected_players = set(plan.player_ids)
    actual_players = set(by_player)
    if actual_players != expected_players:
        missing = sorted(expected_players - actual_players, key=int)
        extra = sorted(actual_players - expected_players, key=int)
        raise ValueError(
            f"Incomplete or mismatched match bundle for match_id={plan.match_id}: "
            f"missing={missing[:5]} extra={extra[:5]}"
        )

    packed_players: list[dict[str, Any]] = []
    for pid in plan.player_ids:
        outcome = by_player[pid]
        if outcome.http_status == 200:
            assert outcome.raw_body is not None
            # Fail closed before persisting if any 200 body is a challenge or malformed JSON.
            parse_player_heatmap_body(outcome.raw_body)
            raw_hash = hashlib.sha256(outcome.raw_body).hexdigest()
            raw_b64: Optional[str] = base64.b64encode(outcome.raw_body).decode("ascii")
        else:
            raw_hash = None
            raw_b64 = None
        packed_players.append(
            {
                "player_id": pid,
                "http_status": outcome.http_status,
                "request_path": outcome.request_path,
                "fetched_at": outcome.fetched_at,
                "raw_content_hash": raw_hash,
                "raw_body_b64": raw_b64,
            }
        )

    bundle = {
        "schema_version": HEATMAP_BUNDLE_SCHEMA_VERSION,
        "league": plan.league,
        "season": plan.season,
        "source_tournament_id": plan.source_tournament_id,
        "source_season_id": plan.source_season_id,
        "match_id": plan.match_id,
        "players": packed_players,
    }
    return json.dumps(bundle, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def parse_match_bundle_bytes(bundle_bytes: bytes) -> tuple[dict[str, Any], list[PlayerFetchOutcome]]:
    """Decode and integrity-verify one match-level raw heatmap bundle."""
    if not isinstance(bundle_bytes, (bytes, bytearray)):
        raise TypeError("bundle_bytes must be bytes")
    try:
        bundle = json.loads(bytes(bundle_bytes).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Invalid UTF-8 JSON in match heatmap bundle") from exc
    if not isinstance(bundle, dict):
        raise ValueError("Match heatmap bundle root must be a JSON object")
    if bundle.get("schema_version") != HEATMAP_BUNDLE_SCHEMA_VERSION:
        raise ValueError(f"Unsupported heatmap bundle schema_version: {bundle.get('schema_version')!r}")

    meta = {
        "league": validate_canonical_league(bundle.get("league")),
        "season": validate_season_key(bundle.get("season")),
        "source_tournament_id": validate_positive_decimal_id(
            bundle.get("source_tournament_id"), name="source_tournament_id"
        ),
        "source_season_id": validate_positive_decimal_id(
            bundle.get("source_season_id"), name="source_season_id"
        ),
        "match_id": validate_positive_decimal_id(bundle.get("match_id"), name="match_id"),
    }
    players = bundle.get("players")
    if not isinstance(players, list) or not players:
        raise ValueError("Match heatmap bundle must contain a non-empty 'players' list")

    outcomes: list[PlayerFetchOutcome] = []
    seen_players: set[str] = set()
    for idx, entry in enumerate(players):
        if not isinstance(entry, Mapping):
            raise ValueError(f"players[{idx}] must be an object")
        pid = validate_positive_decimal_id(entry.get("player_id"), name=f"players[{idx}].player_id")
        if pid in seen_players:
            raise ValueError(f"Duplicate player_id={pid} in match bundle")
        seen_players.add(pid)
        http_status = entry.get("http_status")
        if http_status == 200:
            raw_b64 = entry.get("raw_body_b64")
            expected_hash = entry.get("raw_content_hash")
            if not isinstance(raw_b64, str) or not raw_b64:
                raise ValueError(f"players[{idx}] HTTP 200 missing raw_body_b64")
            try:
                raw_body = base64.b64decode(raw_b64.encode("ascii"), validate=True)
            except Exception as exc:
                raise ValueError(f"players[{idx}] invalid base64 raw_body_b64") from exc
            actual_hash = hashlib.sha256(raw_body).hexdigest()
            if actual_hash != expected_hash:
                raise ValueError(
                    f"players[{idx}] raw_content_hash mismatch: expected={expected_hash!r}, actual={actual_hash!r}"
                )
        elif http_status == 404:
            raw_body = None
        else:
            raise ValueError(f"players[{idx}] unsupported http_status={http_status!r}")

        outcomes.append(
            PlayerFetchOutcome(
                match_id=meta["match_id"],
                player_id=pid,
                http_status=http_status,
                raw_body=raw_body,
                fetched_at=str(entry.get("fetched_at") or ""),
                request_path=str(entry.get("request_path") or ""),
            )
        )
    return meta, outcomes


def parse_match_bundle_to_bronze_rows(
    bundle_bytes: bytes,
    *,
    raw_blob_key: str,
    batch_id: str,
    ingested_at: Optional[datetime] = None,
    bundle_content_hash: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Parse one verified match-level raw heatmap bundle into Bronze rows."""
    if not isinstance(raw_blob_key, str) or not raw_blob_key.strip():
        raise ValueError("raw_blob_key must be a non-empty string")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id must be a non-empty string")

    meta, outcomes = parse_match_bundle_bytes(bundle_bytes)
    actual_bundle_hash = hashlib.sha256(bundle_bytes).hexdigest()
    if bundle_content_hash is not None and bundle_content_hash != actual_bundle_hash:
        raise ValueError(
            f"bundle_content_hash mismatch: expected={bundle_content_hash!r}, actual={actual_bundle_hash!r}"
        )
    ts = ingested_at or datetime.now(timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    else:
        ts = ts.astimezone(timezone.utc)

    rows: list[dict[str, Any]] = []
    for outcome in outcomes:
        if outcome.http_status == 200:
            assert outcome.raw_body is not None
            parsed = parse_player_heatmap_body(outcome.raw_body)
            raw_hash: Optional[str] = hashlib.sha256(outcome.raw_body).hexdigest()
            status = "ok" if parsed.point_count > 0 else "empty"
            point_count = parsed.point_count
            points_json: Optional[str] = parsed.points_json
            x_min, x_max, x_mean = parsed.x_min, parsed.x_max, parsed.x_mean
            y_min, y_max, y_mean = parsed.y_min, parsed.y_max, parsed.y_mean
        else:
            raw_hash = None
            status = "not_found"
            point_count = 0
            points_json = None
            x_min = x_max = x_mean = y_min = y_max = y_mean = None

        rows.append(
            {
                "league": meta["league"],
                "season": meta["season"],
                "source_tournament_id": meta["source_tournament_id"],
                "source_season_id": meta["source_season_id"],
                "match_id": meta["match_id"],
                "player_id": outcome.player_id,
                "status": status,
                "http_status": outcome.http_status,
                "point_count": point_count,
                "points_json": points_json,
                "x_min": x_min,
                "x_max": x_max,
                "x_mean": x_mean,
                "y_min": y_min,
                "y_max": y_max,
                "y_mean": y_mean,
                "coordinate_system": HEATMAP_COORDINATE_SYSTEM,
                "parser_version": HEATMAP_PARSER_VERSION,
                "raw_content_hash": raw_hash,
                "bundle_content_hash": actual_bundle_hash,
                "raw_blob_key": raw_blob_key,
                "fetched_at": outcome.fetched_at,
                "_source": "sofascore",
                "_entity_type": "player_heatmap",
                "_batch_id": batch_id,
                "_ingested_at": ts,
            }
        )
    return rows


__all__ = [
    "DEFAULT_FRESH_SEASONS",
    "DEFAULT_HEATMAP_HOST",
    "DEFAULT_HEATMAP_IMPERSONATE",
    "DEFAULT_MIN_MATCH_AGE_HOURS",
    "HEATMAP_BRONZE_ARROW_SCHEMA",
    "HEATMAP_BRONZE_TABLE",
    "HEATMAP_BUNDLE_ENDPOINT",
    "HEATMAP_BUNDLE_SCHEMA_VERSION",
    "HEATMAP_COORDINATE_SYSTEM",
    "HEATMAP_NATURAL_KEYS",
    "HEATMAP_PARSER_VERSION",
    "HEATMAP_PARTITION_COLS",
    "HeatmapCandidate",
    "MatchHeatmapPlan",
    "ParsedPlayerHeatmap",
    "PlayerFetchOutcome",
    "build_match_bundle_bytes",
    "build_match_plans",
    "heatmap_request_path",
    "match_bundle_target",
    "parse_match_bundle_bytes",
    "parse_match_bundle_to_bronze_rows",
    "parse_player_heatmap_body",
    "validate_canonical_league",
    "validate_positive_decimal_id",
    "validate_season_key",
]
