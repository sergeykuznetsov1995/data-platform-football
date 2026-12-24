"""Atomic PyIceberg/Bronze publication helpers for ESPN deep collection."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import uuid

import pandas as pd
import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteSpec

from .bronze_rows import BatchStamp, _lineage
from .bronze_schema import (
    BRONZE_DATABASE,
    LINEUP_TABLE,
    MATCH_TABLE,
    PARTITION_SPEC,
    TABLES,
    TEAM_STATS_TABLE,
)
from .bronze_writer import (
    FULL_NATURAL_KEYS,
    BronzeBatchError,
    _parse_delete_filter,
    delete_filter,
    stored_rows,
)
from .deep_parser import PARSER_VERSION, mask_xg, play_values
from .deep_schema import PLAYS_KEY, PLAYS_SCHEMA, PLAYS_TABLE
from .deep_store import edition_lock
from .parser_common import EspnParseError, canonical_json
from .trino_manager import (
    ensure_pyiceberg_table,
    extract_pyiceberg_writer,
    replace_partition_events,
)
from .wave_plan import _raw_ref

def _manifest(result):
    raw = _raw_ref(result)
    return {"raw_uri": raw.raw_uri, "raw_sha256": raw.raw_sha256,
            "fetched_at": raw.fetched_at.isoformat()}


def _replace(trino, table, schema, rows, scope, stamp, *, match_keys=None):
    pa.Table.from_pylist(rows, schema=schema)
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.exceptions import NoSuchTableError

        scopes: dict[tuple[str, int], set[int]] = {}
        if match_keys is not None:
            for slug, yr, eid in match_keys:
                scopes.setdefault((slug, int(yr)), set()).add(int(eid))
        else:
            for slug, yr, eids in _parse_delete_filter(scope):
                scopes.setdefault((slug, int(yr)), set()).update(eids)

        rows_by_edition: dict[tuple[str, int], list[dict]] = {}
        for row in rows:
            rows_by_edition.setdefault(
                (row["competition_slug"], int(row["season_year"])), []
            ).append(row)

        part_cols = tuple(col for col, _ in PARTITION_SPEC)
        if table == MATCH_TABLE:
            for slug, year in sorted(scopes):
                edition_rows = rows_by_edition.get((slug, year), [])
                if not edition_rows:
                    continue
                spec = WriteSpec(
                    database=BRONZE_DATABASE,
                    table=MATCH_TABLE,
                    mode="upsert_scope",
                    natural_key=FULL_NATURAL_KEYS[MATCH_TABLE],
                    scope_filter={"competition_slug": slug, "season_year": year},
                    source="espn",
                    batch_id=stamp.batch_id,
                    dedup_policy="keep_last",
                )
                try:
                    pywriter.commit_batch(edition_rows, spec)
                except NoSuchTableError:
                    ensure_pyiceberg_table(
                        pywriter,
                        BRONZE_DATABASE,
                        MATCH_TABLE,
                        TABLES[MATCH_TABLE],
                        partition_columns=part_cols,
                    )
                    pywriter.commit_batch(edition_rows, spec)
            return

        nk = (
            ("competition_slug", "season_year", *PLAYS_KEY)
            if table == PLAYS_TABLE
            else FULL_NATURAL_KEYS[table]
        )
        for (slug, year), eids in sorted(scopes.items()):
            replace_partition_events(
                pywriter,
                database=BRONZE_DATABASE,
                table=table,
                arrow_schema=schema,
                natural_key=nk,
                slug=slug,
                year=year,
                event_ids=eids,
                incoming_rows=rows_by_edition.get((slug, year), []),
                batch_id=stamp.batch_id,
            )
        return

    frame = pd.DataFrame(rows, columns=schema.names)
    written = trino.insert_dataframe_atomic(
        "bronze", table, frame, delete_filter=scope,
        staging_id=f"b{stamp.batch_id}", single_statement_replace=True,
        target_column_types=trino.arrow_schema_to_trino(schema),
    )
    if written != len(rows):
        raise BronzeBatchError(f"{table}: inserted {written}, expected {len(rows)}")


def publish_deep(*, trino, slug, year, event_id, plays, teams, manifest, has_xg,
                 state_dir=None):
    """Children before marker; Summary rows are read again under the same lock.

    A complete existing first stage is never replaced by a partial one. A
    failure after a child commit leaves the marker pending and is replayable.
    """
    if len(plays) < 1000 or len(teams) != 2 or len({play["id"] for play, _ in plays}) != len(plays):
        raise EspnParseError("deep publication is incomplete")
    scope = delete_filter(slug, year, [event_id])
    match_keys = [(slug, int(year), int(event_id))]
    with edition_lock(slug, year, state_dir):
        matches = stored_rows(trino, MATCH_TABLE, scope)
        if len(matches) != 1:
            raise EspnParseError("deep publication needs one stored match")
        match = matches[0]
        if not match["played_final"] or match["first_published_at"] is None or match["duplicate_of"] is not None:
            raise EspnParseError("deep publication needs a published played owner")
        team_rows = stored_rows(trino, TEAM_STATS_TABLE, scope)
        if match["deep_state"] == "completed":
            if has_xg is not True or len(team_rows) == 2 and all(
                row["deep_stats_json"] is not None and
                json.loads(row["deep_stats_json"]).get("has_xg") is True
                for row in team_rows
            ):
                return False
        expected = {match["home_team_id"], match["away_team_id"]}
        if (None in expected or len(expected) != 2 or set(teams) != expected
                or not {row["team_id"] for row in team_rows}.issubset(expected)
                or len({row["team_id"] for row in team_rows}) != len(team_rows)):
            raise EspnParseError("deep team identities differ from Summary")
        stamp = BatchStamp(uuid.uuid4().hex, datetime.now(timezone.utc).replace(tzinfo=None))
        present = {row["team_id"] for row in team_rows}
        for side in ("home", "away"):
            team_id = match[f"{side}_team_id"]
            if team_id not in present:
                _, raw = teams[team_id]
                team_rows.append({
                    **dict.fromkeys(TABLES[TEAM_STATS_TABLE].names),
                    "competition_slug": slug, "season_year": year, "event_id": event_id,
                    "team_id": team_id, "team": match[f"{side}_team"], "home_away": side,
                    "team_stats_state": match["team_stats_state"],
                    **_lineage(raw=raw, parser_version=PARSER_VERSION, stamp=stamp),
                })
        rows = []
        for play, raw in plays:
            rows.append({"competition_slug": slug, "season_year": year, "event_id": event_id,
                         **play_values(play, has_xg),
                         **_lineage(raw=raw, parser_version=PARSER_VERSION, stamp=stamp)})
        for row in team_rows:
            body, raw = teams[row["team_id"]]
            row["deep_stats_json"] = canonical_json({
                "parser_version": PARSER_VERSION, "has_xg": has_xg,
                "statistics": mask_xg(body, has_xg), "manifest": manifest,
                "players_state": "pending",
            })
            row["_batch_id"], row["_ingested_at"] = stamp.batch_id, stamp.ingested_at
        match["deep_state"] = "completed"
        match["_batch_id"], match["_ingested_at"] = stamp.batch_id, stamp.ingested_at
        # Validate every frame before the first commit.
        pa.Table.from_pylist(rows, schema=PLAYS_SCHEMA)
        pa.Table.from_pylist(team_rows, schema=TABLES[TEAM_STATS_TABLE])
        pa.Table.from_pylist([match], schema=TABLES[MATCH_TABLE])
        _replace(trino, PLAYS_TABLE, PLAYS_SCHEMA, rows, scope, stamp,
                 match_keys=match_keys)
        _replace(trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], team_rows, scope, stamp,
                 match_keys=match_keys)
        _replace(trino, MATCH_TABLE, TABLES[MATCH_TABLE], [match], scope, stamp,
                 match_keys=match_keys)
        return True


def _check_roster(rosters, lineup):
    """Played roster players must be Summary lineup athletes of the same team."""
    for team_id, roster in rosters.items():
        known = {row["athlete_id"] for row in lineup if row["team_id"] == team_id}
        if not {athlete for athlete, played in roster.items() if played} <= known:
            raise EspnParseError("roster player is not in the Summary lineup")


def publish_players(*, trino, slug, year, event_id, rosters, players, manifest, has_xg,
                    state_dir=None, skip_if_captured=False):
    """Lineup statistics before the team marker, under the edition lock.

    ``rosters=None`` marks a match without a captured lineup as not applicable.
    When ``skip_if_captured=True``, a lineup captured concurrently after the
    plan snapshot returns ``False`` instead of failing and deferring a full day.
    Lineup rows outside the roster are kept as they are; a repeat is a no-op.
    """
    scope = delete_filter(slug, year, [event_id])
    match_keys = [(slug, int(year), int(event_id))]
    with edition_lock(slug, year, state_dir):
        matches = stored_rows(trino, MATCH_TABLE, scope)
        if len(matches) != 1 or matches[0]["deep_state"] != "completed":
            raise EspnParseError("player publication needs a completed first stage")
        match = matches[0]
        team_rows = stored_rows(trino, TEAM_STATS_TABLE, scope)
        expected = {match["home_team_id"], match["away_team_id"]}
        if len(team_rows) != 2 or {row["team_id"] for row in team_rows} != expected:
            raise EspnParseError("player publication needs both team rows")
        envelopes = {row["team_id"]: json.loads(row["deep_stats_json"] or "{}") for row in team_rows}
        states = {envelope.get("players_state") for envelope in envelopes.values()}
        if states != {"pending"} and not (states == {"not_applicable"} and rosters is not None
                                          and match["lineup_state"] == "captured"):
            return False
        stamp = BatchStamp(uuid.uuid4().hex, datetime.now(timezone.utc).replace(tzinfo=None))
        lineup = []
        if rosters is None:
            if match["lineup_state"] == "captured":
                if skip_if_captured:
                    return False
                raise EspnParseError("captured lineup needs player statistics")
            states = dict.fromkeys(expected, {"players_state": "not_applicable"})
        else:
            if match["lineup_state"] != "captured" or set(rosters) != expected:
                raise EspnParseError("rosters differ from the Summary match")
            lineup = stored_rows(trino, LINEUP_TABLE, scope)
            _check_roster(rosters, lineup)
            played = {(team_id, athlete) for team_id, roster in rosters.items()
                      for athlete, flag in roster.items() if flag}
            if set(players) != played:
                raise EspnParseError("player statistics are incomplete")
            for row in lineup:
                player = players.get((row["team_id"], row["athlete_id"]))
                if player is not None:
                    body, entry = player
                    row["deep_stats_json"] = canonical_json({
                        "parser_version": PARSER_VERSION, "has_xg": has_xg,
                        "statistics": mask_xg(body, has_xg), "manifest": entry,
                    })
                    row["_batch_id"], row["_ingested_at"] = stamp.batch_id, stamp.ingested_at
            # Unused substitutes are absent by definition, not a gap.
            states = {team_id: {"players_state": "completed",
                                "unused": sorted(athlete for athlete, flag in roster.items() if not flag),
                                "roster_manifest": [entry for entry in manifest if entry["team_id"] == team_id]}
                      for team_id, roster in rosters.items()}
            pa.Table.from_pylist(lineup, schema=TABLES[LINEUP_TABLE])
        for row in team_rows:
            row["deep_stats_json"] = canonical_json({**envelopes[row["team_id"]], **states[row["team_id"]]})
            row["_batch_id"], row["_ingested_at"] = stamp.batch_id, stamp.ingested_at
        pa.Table.from_pylist(team_rows, schema=TABLES[TEAM_STATS_TABLE])
        if lineup:
            _replace(trino, LINEUP_TABLE, TABLES[LINEUP_TABLE], lineup, scope, stamp,
                     match_keys=match_keys)
        _replace(trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], team_rows, scope, stamp,
                 match_keys=match_keys)
        return True


def publish_players_batch(*, trino, slug, year, items, state_dir=None):
    """Publish a batch of same-edition matches' player statistics under one lock.

    Each entry of ``items`` is ``(event_id, rosters, players, manifest, has_xg,
    skip_if_captured)``.  Returns ``(completed_count, not_applicable_count)``.
    """
    if not items:
        return 0, 0
    event_ids = [int(item[0]) for item in items]
    if len(set(event_ids)) != len(event_ids):
        raise EspnParseError("duplicate event_id in player batch")
    scope = delete_filter(slug, year, event_ids)
    with edition_lock(slug, year, state_dir):
        matches_by_id: dict[int, dict] = {}
        for row in stored_rows(trino, MATCH_TABLE, scope):
            eid = int(row["event_id"])
            if eid in matches_by_id:
                raise EspnParseError("player publication found duplicate match rows")
            matches_by_id[eid] = row
        teams_by_id: dict[int, list[dict]] = {}
        for row in stored_rows(trino, TEAM_STATS_TABLE, scope):
            teams_by_id.setdefault(int(row["event_id"]), []).append(row)

        active = []
        captured_ids = []
        for event_id, rosters, players, manifest, has_xg, skip_if_captured in items:
            eid = int(event_id)
            match = matches_by_id.get(eid)
            if match is None or match["deep_state"] != "completed":
                raise EspnParseError("player publication needs a completed first stage")
            team_rows = teams_by_id.get(eid, [])
            expected = {match["home_team_id"], match["away_team_id"]}
            if len(team_rows) != 2 or {row["team_id"] for row in team_rows} != expected:
                raise EspnParseError("player publication needs both team rows")
            envelopes = {row["team_id"]: json.loads(row["deep_stats_json"] or "{}") for row in team_rows}
            states = {envelope.get("players_state") for envelope in envelopes.values()}
            if states != {"pending"} and not (
                states == {"not_applicable"} and rosters is not None
                and match["lineup_state"] == "captured"
            ):
                continue
            if rosters is None:
                if match["lineup_state"] == "captured":
                    if skip_if_captured:
                        continue
                    raise EspnParseError("captured lineup needs player statistics")
            else:
                if match["lineup_state"] != "captured" or set(rosters) != expected:
                    raise EspnParseError("rosters differ from the Summary match")
                captured_ids.append(eid)
            active.append((eid, rosters, players, manifest, has_xg, team_rows, envelopes, expected))

        if not active:
            return 0, 0

        lineup_by_id: dict[int, list[dict]] = {}
        if captured_ids:
            lineup_scope = delete_filter(slug, year, captured_ids)
            for row in stored_rows(trino, LINEUP_TABLE, lineup_scope):
                lineup_by_id.setdefault(int(row["event_id"]), []).append(row)

        stamp = BatchStamp(uuid.uuid4().hex, datetime.now(timezone.utc).replace(tzinfo=None))
        combined_lineup: list[dict] = []
        lineup_keys: list[tuple[str, int, int]] = []
        combined_teams: list[dict] = []
        team_keys: list[tuple[str, int, int]] = []
        completed_count = 0
        not_applicable_count = 0

        for eid, rosters, players, manifest, has_xg, team_rows, envelopes, expected in active:
            if rosters is None:
                states = dict.fromkeys(expected, {"players_state": "not_applicable"})
                not_applicable_count += 1
            else:
                lineup = lineup_by_id.get(eid, [])
                _check_roster(rosters, lineup)
                played = {(team_id, athlete) for team_id, roster in rosters.items()
                          for athlete, flag in roster.items() if flag}
                if set(players) != played:
                    raise EspnParseError("player statistics are incomplete")
                for row in lineup:
                    player = players.get((row["team_id"], row["athlete_id"]))
                    if player is not None:
                        body, entry = player
                        row["deep_stats_json"] = canonical_json({
                            "parser_version": PARSER_VERSION, "has_xg": has_xg,
                            "statistics": mask_xg(body, has_xg), "manifest": entry,
                        })
                        row["_batch_id"], row["_ingested_at"] = stamp.batch_id, stamp.ingested_at
                states = {
                    team_id: {
                        "players_state": "completed",
                        "unused": sorted(athlete for athlete, flag in roster.items() if not flag),
                        "roster_manifest": [entry for entry in manifest if entry["team_id"] == team_id],
                    }
                    for team_id, roster in rosters.items()
                }
                if lineup:
                    combined_lineup.extend(lineup)
                    lineup_keys.append((slug, int(year), eid))
                completed_count += 1
            for row in team_rows:
                row["deep_stats_json"] = canonical_json({**envelopes[row["team_id"]], **states[row["team_id"]]})
                row["_batch_id"], row["_ingested_at"] = stamp.batch_id, stamp.ingested_at
            combined_teams.extend(team_rows)
            team_keys.append((slug, int(year), eid))

        if combined_lineup:
            pa.Table.from_pylist(combined_lineup, schema=TABLES[LINEUP_TABLE])
        pa.Table.from_pylist(combined_teams, schema=TABLES[TEAM_STATS_TABLE])
        if combined_lineup:
            _replace(
                trino, LINEUP_TABLE, TABLES[LINEUP_TABLE], combined_lineup,
                delete_filter(slug, year, [key[2] for key in lineup_keys]),
                stamp, match_keys=lineup_keys,
            )
        _replace(
            trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], combined_teams,
            delete_filter(slug, year, [key[2] for key in team_keys]),
            stamp, match_keys=team_keys,
        )
        return completed_count, not_applicable_count
