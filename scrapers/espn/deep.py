"""Resumable current-season deep collection, only through the scheduled DAG.

Only published, played, non-duplicate matches enter the queue. Registry probes
and retries use the same history gate and its atomic 20% deep sub-quota.
The first stage completes plays + both teams; the second one, per edition after
the first, fills played lineup rows from core rosters and player statistics.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import logging
import sys
import uuid

import pandas as pd
import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteSpec

from . import urls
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
from .deep_parser import (PARSER_VERSION, collect_plays, deep_level, mask_xg, parse_page,
                          parse_roster, play_values, player_statistics, statistics,
                          xg_support)
from .deep_schema import PLAYS_KEY, PLAYS_SCHEMA, PLAYS_TABLE
from .deep_store import (PLAYER_RETRY_TABLE, RETRY_TABLE, Depth, client_state_dir, edition_lock,
                         load_depths, load_retries_for_editions, save_depths, save_retries)
from .history import history_stopped, live_debt
from .history_report import render_live_debt_sql, render_live_debt_where
from .journal import flush_journal, journal_rows
from .parallel import interruptible_sleep, protected
from .parser_common import EspnParseError, canonical_json
from .transport_contracts import (AllOriginsBlocked, DailyCapExceeded, EndpointType,
                                  InvalidJsonError, LaneClosed, EspnTransportError)
from .trino_manager import (
    combine_or_expressions,
    ensure_pyiceberg_table,
    extract_pyiceberg_writer,
    replace_partition_events,
    scan_pyiceberg_rows,
)
from .wave import _fetch, _raw_ref, is_live_debt_match_row, live_debt_bounds

_PLAYER_ENDPOINTS = (EndpointType.ROSTER, EndpointType.PLAYER_STATISTICS)
# Match TrinoBudget's 60 s per-table scan interval (#2130 / #1986).
LIVE_DEBT_REFRESH_INTERVAL = timedelta(seconds=60)
# Same-edition Stage 2 (players) matches published together under one edition
# lock so TrinoBudget pays one cooldown per batch instead of per match.
DEEP_PLAYERS_BATCH = 5
# not_applicable is requeued once a later Summary captures the lineup.
PLAYERS_PENDING_SQL = (
    "SELECT t.event_id FROM iceberg.bronze.espn_team_stats t "
    "JOIN iceberg.bronze.espn_match m ON m.competition_slug = t.competition_slug "
    "AND m.season_year = t.season_year AND m.event_id = t.event_id "
    "WHERE t.competition_slug = ? AND t.season_year = ? "
    "AND (json_extract_scalar(t.deep_stats_json, '$.players_state') = 'pending' "
    "OR json_extract_scalar(t.deep_stats_json, '$.players_state') = 'not_applicable' "
    "AND m.lineup_state = 'captured') "
    "GROUP BY t.event_id HAVING count(*) = 2 ORDER BY t.event_id"
)
# Raw bodies of an interrupted match are replayed; failures defer longer (1 day).
PLAYER_RAW_TTL = timedelta(hours=12)


def _manifest(result):
    raw = _raw_ref(result)
    return {"raw_uri": raw.raw_uri, "raw_sha256": raw.raw_sha256,
            "fetched_at": raw.fetched_at.isoformat()}


def _replace(trino, table, schema, rows, scope, stamp, *, replace_frame=None, match_keys=None):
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

    # Keep nullable integer columns (e.g. team_id/period in espn_plays) as Python ints
    # rather than float64 when formatting grouped JSON/literal replacements.
    frame_dtype = object if replace_frame is not None else None
    frame = pd.DataFrame(rows, columns=schema.names, dtype=frame_dtype)
    if replace_frame is not None and match_keys is not None:
        written = replace_frame(
            trino, table, frame,
            match_keys=match_keys, delete_filter=scope,
            staging_id=f"b{stamp.batch_id}",
        )
    else:
        written = trino.insert_dataframe_atomic(
            "bronze", table, frame, delete_filter=scope,
            staging_id=f"b{stamp.batch_id}", single_statement_replace=True,
            target_column_types=trino.arrow_schema_to_trino(schema),
        )
    if written != len(rows):
        raise BronzeBatchError(f"{table}: inserted {written}, expected {len(rows)}")


def publish_deep(*, trino, slug, year, event_id, plays, teams, manifest, has_xg,
                 state_dir=None, replace_frame=None):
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
                 replace_frame=replace_frame, match_keys=match_keys)
        _replace(trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], team_rows, scope, stamp,
                 replace_frame=replace_frame, match_keys=match_keys)
        _replace(trino, MATCH_TABLE, TABLES[MATCH_TABLE], [match], scope, stamp,
                 replace_frame=replace_frame, match_keys=match_keys)
        return True


def _check_roster(rosters, lineup):
    """Played roster players must be Summary lineup athletes of the same team."""
    for team_id, roster in rosters.items():
        known = {row["athlete_id"] for row in lineup if row["team_id"] == team_id}
        if not {athlete for athlete, played in roster.items() if played} <= known:
            raise EspnParseError("roster player is not in the Summary lineup")


def publish_players(*, trino, slug, year, event_id, rosters, players, manifest, has_xg,
                    state_dir=None, replace_frame=None, skip_if_captured=False):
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
                     replace_frame=replace_frame, match_keys=match_keys)
        _replace(trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], team_rows, scope, stamp,
                 replace_frame=replace_frame, match_keys=match_keys)
        return True


def publish_players_batch(*, trino, slug, year, items, state_dir=None, replace_frame=None):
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
                stamp, replace_frame=replace_frame, match_keys=lineup_keys,
            )
        _replace(
            trino, TEAM_STATS_TABLE, TABLES[TEAM_STATS_TABLE], combined_teams,
            delete_filter(slug, year, [key[2] for key in team_keys]),
            stamp, replace_frame=replace_frame, match_keys=team_keys,
        )
        return completed_count, not_applicable_count


def _build_deep_plan_query(live_targets, now, probe_editions, full_editions):
    """Build one single-scan espn_match query for live debt and deep candidates."""
    needed = sorted({(slug, int(year)) for slug, year in (*probe_editions, *full_editions)})
    full_sorted = sorted({(slug, int(year)) for slug, year in full_editions})
    debt_where = render_live_debt_where(live_targets, now)
    if not needed:
        return render_live_debt_sql(live_targets, now), None, False
    needed_pred = (
        "(competition_slug, season_year) IN (VALUES "
        + ", ".join("(?, ?)" for _ in needed)
        + ")"
    )
    if full_sorted:
        full_pred = (
            "(competition_slug, season_year) IN (VALUES "
            + ", ".join("(?, ?)" for _ in full_sorted)
            + ")"
        )
    else:
        full_pred = "false"
    sql = (
        "SELECT COALESCE(p.is_debt, 0) AS is_debt, "
        "p.competition_slug, p.season_year, p.event_id, "
        "p.home_team_id, p.away_team_id, p.deep_state, p.lineup_state "
        "FROM (VALUES (1)) AS _sentinel(flag) "
        "LEFT JOIN ("
        "SELECT is_debt, competition_slug, season_year, event_id, "
        "home_team_id, away_team_id, deep_state, lineup_state "
        "FROM ("
        f"SELECT CASE WHEN ({debt_where}) THEN 1 ELSE 0 END AS is_debt, "
        "competition_slug, season_year, event_id, "
        "home_team_id, away_team_id, deep_state, lineup_state, "
        f"CASE WHEN ({debt_where}) THEN 1 WHEN {full_pred} THEN 1 "
        "ELSE row_number() OVER (PARTITION BY competition_slug, season_year ORDER BY event_id) "
        "END AS rn "
        "FROM iceberg.bronze.espn_match "
        "WHERE duplicate_of IS NULL AND ("
        f"({debt_where}) OR (played_final = true AND first_published_at IS NOT NULL AND {needed_pred})"
        ")) AS filtered WHERE rn = 1"
        ") AS p ON true "
        "ORDER BY is_debt DESC, competition_slug, season_year, event_id"
    )
    params = tuple(value for edition in (*full_sorted, *needed) for value in edition)
    return sql, params, True


def _load_deep_plan_pyiceberg(pywriter, live_targets, now, probe_editions, full_editions):
    """Single PyIceberg scan of espn_match for live_debt and deep probe/full candidates."""
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import And, EqualTo, GreaterThan, IsNull, LessThan, Or

    needed = {(slug, int(year)) for slug, year in (*probe_editions, *full_editions)}
    full_set = {(slug, int(year)) for slug, year in full_editions}
    if not needed:
        try:
            debt = live_debt(pywriter, live_targets, now)
        except NoSuchTableError as exc:
            raise LaneClosed("live debt or unknown live state") from exc
        if debt != 0:
            raise LaneClosed("live debt or unknown live state")
        return {}

    target_set, since_naive, until_naive = live_debt_bounds(live_targets, now)
    needed_expr = combine_or_expressions(
        [
            And(EqualTo("competition_slug", slug), EqualTo("season_year", year))
            for slug, year in sorted(needed)
        ]
    )
    debt_expr = And(
        GreaterThan("kickoff", since_naive),
        LessThan("kickoff", until_naive),
        IsNull("first_published_at"),
        IsNull("duplicate_of"),
    )
    plan_filter = Or(debt_expr, And(IsNull("duplicate_of"), needed_expr))
    try:
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            MATCH_TABLE,
            columns=(
                "competition_slug",
                "season_year",
                "event_id",
                "home_team_id",
                "away_team_id",
                "deep_state",
                "lineup_state",
                "played_final",
                "first_published_at",
                "duplicate_of",
                "kickoff",
                "disposition",
                "terminal_nonplayed",
                "status",
                "status_checked_at",
            ),
            row_filter_expr=plan_filter,
            missing_ok=False,
        )
    except NoSuchTableError as exc:
        raise LaneClosed("live debt or unknown live state") from exc
    grouped: dict[tuple[str, int], list[dict]] = {}
    for rec in records:
        if is_live_debt_match_row(rec, target_set, since_naive, until_naive):
            raise LaneClosed("live debt or unknown live state")
        if (
            rec.get("duplicate_of") is None
            and rec.get("played_final") is True
            and rec.get("first_published_at") is not None
            and rec.get("competition_slug") is not None
            and rec.get("season_year") is not None
            and rec.get("event_id") is not None
        ):
            key = (rec["competition_slug"], int(rec["season_year"]))
            if key in needed:
                grouped.setdefault(key, []).append(rec)

    candidates_by_edition: dict[tuple[str, int], list[tuple]] = {}
    for key in sorted(grouped):
        ordered = sorted(grouped[key], key=lambda item: int(item["event_id"]))
        if key not in full_set:
            ordered = ordered[:1]
        candidates_by_edition[key] = [
            (
                int(r["event_id"]),
                r["home_team_id"],
                r["away_team_id"],
                r["deep_state"],
                r["lineup_state"],
            )
            for r in ordered
        ]
    return candidates_by_edition


def _load_team_stats_summary(trino, editions):
    """Single-scan espn_team_stats summary for xG upgrades and pending players."""
    keys = sorted({(slug, int(year)) for slug, year in editions})
    summary = {key: {} for key in keys}
    if not keys:
        return summary

    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo

        predicates = [
            And(EqualTo("competition_slug", slug), EqualTo("season_year", year))
            for slug, year in keys
        ]
        expr = combine_or_expressions(predicates)
        records = scan_pyiceberg_rows(
            pywriter,
            BRONZE_DATABASE,
            TEAM_STATS_TABLE,
            columns=("competition_slug", "season_year", "event_id", "deep_stats_json"),
            row_filter_expr=expr,
            missing_ok=True,
        )
        counts: dict[tuple[str, int, int], list[int]] = {}
        for rec in records:
            key = (rec["competition_slug"], int(rec["season_year"]))
            if key not in summary or rec.get("event_id") is None:
                continue
            acc = counts.setdefault((*key, int(rec["event_id"])), [0, 0, 0, 0])
            acc[0] += 1
            raw_json = rec.get("deep_stats_json")
            if raw_json is not None:
                try:
                    env = json.loads(raw_json)
                except (TypeError, ValueError):
                    env = None
                if isinstance(env, dict):
                    if env.get("has_xg") is True or env.get("has_xg") == "true":
                        acc[1] += 1
                    pstate = env.get("players_state")
                    if pstate == "pending":
                        acc[2] += 1
                    elif pstate == "not_applicable":
                        acc[3] += 1
        for (slug, year, eid), (t_rows, xg_true, p_pend, p_na) in counts.items():
            summary[(slug, year)][eid] = (t_rows, xg_true, p_pend, p_na)
        return summary

    values = ", ".join("(?, ?)" for _ in keys)
    rows = trino.execute_query(
        "SELECT competition_slug, season_year, event_id, "
        "count(*) AS team_rows, "
        "count_if(deep_stats_json IS NOT NULL "
        "AND json_extract_scalar(deep_stats_json, '$.has_xg') = 'true') AS xg_true_rows, "
        "count_if(json_extract_scalar(deep_stats_json, '$.players_state') = 'pending') AS players_pending_rows, "
        "count_if(json_extract_scalar(deep_stats_json, '$.players_state') = 'not_applicable') AS players_na_rows "
        "FROM iceberg.bronze.espn_team_stats "
        f"WHERE (competition_slug, season_year) IN (VALUES {values}) "
        "GROUP BY competition_slug, season_year, event_id",
        tuple(value for edition in keys for value in edition),
    )
    for slug, year, event_id, team_rows, xg_true, players_pending, players_na in rows:
        summary.setdefault((slug, int(year)), {})[int(event_id)] = (
            int(team_rows), int(xg_true), int(players_pending), int(players_na),
        )
    return summary


def _normalize_retry_map(raw_retries):
    return {
        int(k): (
            v.astimezone(timezone.utc) if v is not None and v.tzinfo is not None
            else v.replace(tzinfo=timezone.utc) if v is not None else None
        )
        for k, v in raw_retries.items()
    }


def _needs_probe(depth, now):
    if depth is None or depth.checked_at is None:
        return True
    if depth.error is not None:
        checked = depth.checked_at.replace(tzinfo=timezone.utc) if depth.checked_at.tzinfo is None else depth.checked_at
        return now >= checked + timedelta(days=1)
    return False


def _is_full(depth):
    return depth is not None and depth.error is None and depth.deep_level == "full"


def run_deep(*, client, trino, conn, denominator, run_id, deadline,
             stop_file: Path | None, now_fn=lambda: datetime.now(timezone.utc),
             replace_frame=None, debt_refresh_interval: timedelta = LIVE_DEBT_REFRESH_INTERVAL):
    """Serial runner on the shared background pool; no extra workers."""
    if deadline.tzinfo is None:
        raise ValueError("deep deadline must be timezone-aware")
    if client.gate.lane != "history" or client.gate.purpose != "deep":
        raise ValueError("deep requires a history gate with purpose=deep")
    client.run_id, client.task_id = run_id, "run_deep"
    report = {"completed": 0, "failed": 0, "mapped": 0, "waiting": 0, "reason": "idle",
              "players_completed": 0, "players_failed": 0, "players_not_applicable": 0}
    errors = []
    offset = len(client.ledger)
    started_at = now_fn()
    attempt_journal = getattr(client, "attempt_journal", None)
    initial_attempts = ({row["attempt_id"] for row in attempt_journal.rows(started_at)}
                        if attempt_journal is not None else set())
    targets = sorted(denominator.live_targets())
    probe_deadline = started_at + (deadline - started_at) * 0.2
    probing = False
    last_debt_check: datetime | None = None
    pending_depths: dict[tuple[str, int], Depth] = {}
    pending_retries: dict[tuple[str, int, int], datetime | None] = {}
    pending_player_retries: dict[tuple[str, int, int], datetime | None] = {}

    class ProbeBudgetExhausted(LaneClosed):
        pass

    def check_local():
        if history_stopped(stop_file):
            raise LaneClosed("stop file")
        if now_fn() >= deadline:
            raise LaneClosed("deadline")
        if protected(client.gate.snapshot(), now_fn().timestamp()):
            raise LaneClosed("gate protection")
        if probing and now_fn() >= probe_deadline:
            raise ProbeBudgetExhausted("probe budget")

    def check(*, force_debt: bool = False):
        nonlocal last_debt_check
        check_local()
        now = now_fn()
        if force_debt or last_debt_check is None or (now - last_debt_check) >= debt_refresh_interval:
            pywriter = extract_pyiceberg_writer(trino)
            if pywriter is not None:
                from pyiceberg.exceptions import NoSuchTableError

                try:
                    debt = live_debt(pywriter, targets, now)
                except NoSuchTableError as exc:
                    raise LaneClosed("live debt or unknown live state") from exc
                if debt != 0:
                    raise LaneClosed("live debt or unknown live state")
            else:
                debt = trino.execute_query(render_live_debt_sql(targets, now))
                # Unknown evidence is a closed gate, including missing aggregates.
                if len(debt) != 1 or debt[0][0] is None or int(debt[0][0]) != 0:
                    raise LaneClosed("live debt or unknown live state")
            last_debt_check = now_fn()
            if probing and last_debt_check >= probe_deadline:
                raise ProbeBudgetExhausted("probe budget")

    previous_check, previous_sleep = client.before_attempt, client.sleep_fn
    previous_admission, previous_gate_sleep = client.gate.admission_check, client.gate.sleep_fn
    client.before_attempt = check
    client.gate.admission_check = check
    client.sleep_fn = client.gate.sleep_fn = lambda seconds: interruptible_sleep(seconds, check)

    def queue_depth(depth):
        key = (depth.competition_slug, int(depth.source_season_year))
        registry[key] = depth
        pending_depths[key] = depth

    def fetch(request, refresh=True):
        check()
        return _fetch(client, request, force_refresh=refresh)

    def fetch_player(request, parse):
        """Raw replay first; a stale or unreadable cached body is requested once more."""
        try:
            result = fetch(request, refresh=False)
            fetched = _raw_ref(result).fetched_at
            if fetched.tzinfo is None:
                fetched = fetched.replace(tzinfo=timezone.utc)
            if now_fn() - fetched <= PLAYER_RAW_TTL:
                value = parse(result.json_data)
                client.flush()  # each body survives an interruption of the match
                return result, value
        except (InvalidJsonError, EspnParseError):
            # A corrupt cached body must not defer the match every day.
            pass
        result = fetch(request)
        client.flush()
        return result, parse(result.json_data)

    def teams_for(slug, event_id, home, away, manifest):
        teams = {}
        for team_id in (home, away):
            result = fetch(urls.team_statistics(slug, event_id, int(team_id)))
            teams[int(team_id)] = statistics(result.json_data), _raw_ref(result)
            manifest.append({"team_id": int(team_id), **_manifest(result)})
        return teams

    def fetch_players_item(slug, event_id, depth, match_info, preloaded_lineup):
        home_team_id, away_team_id, lineup_state = match_info
        if lineup_state != "captured":
            return depth, (event_id, None, {}, [], depth.has_xg, True)
        manifest, rosters, players = [], {}, {}
        for team_id in (int(home_team_id), int(away_team_id)):
            result, rosters[team_id] = fetch_player(urls.roster(slug, event_id, team_id), parse_roster)
            manifest.append({"team_id": team_id, **_manifest(result)})
        # Identity first: a foreign roster spends no player requests.
        _check_roster(rosters, preloaded_lineup)
        for team_id, roster in rosters.items():
            for athlete, played in roster.items():
                if played:
                    result, body = fetch_player(
                        urls.player_statistics(slug, event_id, team_id, athlete),
                        lambda data, athlete=athlete: player_statistics(data, athlete))
                    players[(team_id, athlete)] = (body, {"athlete_id": athlete, **_manifest(result)})
        support = xg_support([body for body, _ in players.values()])
        has_xg = True if depth.has_xg is True or support is True else depth.has_xg
        if has_xg is True and depth.has_xg is not True:
            depth = replace(depth, has_xg=True, manifest_json=canonical_json([
                *json.loads(depth.manifest_json or "[]"),
                *({"event_id": event_id, **entry} for entry in manifest),
                *({"event_id": event_id, **entry} for _, entry in players.values()),
            ]))
            queue_depth(depth)
        return depth, (event_id, rosters, players, manifest, has_xg, False)

    def publish_prepared_players(slug, year, prepared, player_retries):
        if not prepared:
            return
        state_dir = client_state_dir(client)
        if len(prepared) > 1:
            try:
                completed_cnt, na_cnt = publish_players_batch(
                    trino=trino, slug=slug, year=year, items=prepared,
                    state_dir=state_dir, replace_frame=replace_frame,
                )
                report["players_completed"] += completed_cnt
                report["players_not_applicable"] += na_cnt
                for item in prepared:
                    eid = int(item[0])
                    if eid in player_retries:
                        pending_player_retries[(slug, year, eid)] = None
                return
            except (EspnParseError, EspnTransportError):
                pass
        # Single match (or fault-isolating fallback after a batch validation error).
        for event_id, rosters, players, manifest, has_xg, skip_if_captured in prepared:
            try:
                published = publish_players(
                    trino=trino, slug=slug, year=year, event_id=event_id,
                    rosters=rosters, players=players, manifest=manifest,
                    has_xg=has_xg, state_dir=state_dir,
                    replace_frame=replace_frame, skip_if_captured=skip_if_captured,
                )
                if rosters is None:
                    report["players_not_applicable"] += int(published)
                else:
                    report["players_completed"] += int(published)
                if event_id in player_retries:
                    pending_player_retries[(slug, year, int(event_id))] = None
            except (EspnParseError, EspnTransportError) as exc:
                pending_player_retries[(slug, year, int(event_id))] = now_fn() + timedelta(days=1)
                report["players_failed"] += 1
                errors.append(f"{slug}:{year}:{event_id}: players: {type(exc).__name__}: {exc}")

    registry = {}
    try:
        check_local()
        all_targets = sorted(denominator.targets())
        years = {slug: denominator.row(slug).current_season_year for slug in all_targets}
        # Single scan of espn_depth_v1 for all targets; never re-read per slug.
        registry = load_depths(trino, years.items())

        now = now_fn()
        probe_editions = []
        full_editions = []
        for slug in all_targets:
            year = years[slug]
            if year is None:
                continue
            depth = registry.get((slug, year))
            if _needs_probe(depth, now):
                probe_editions.append((slug, year))
            if _is_full(depth):
                full_editions.append((slug, year))

        # Single scan of espn_match checks live_debt AND fetches probe/full candidates.
        pywriter = extract_pyiceberg_writer(trino)
        if pywriter is not None:
            candidates_by_edition = _load_deep_plan_pyiceberg(
                pywriter, targets, now, probe_editions, full_editions
            )
        else:
            plan_sql, plan_params, combined = _build_deep_plan_query(
                targets, now, probe_editions, full_editions,
            )
            plan_rows = trino.execute_query(plan_sql) if plan_params is None else trino.execute_query(plan_sql, plan_params)
            candidates_by_edition = {}
            if not combined:
                if len(plan_rows) != 1 or plan_rows[0][0] is None or int(plan_rows[0][0]) != 0:
                    raise LaneClosed("live debt or unknown live state")
            else:
                if not plan_rows:
                    raise LaneClosed("live debt or unknown live state")
                for row in plan_rows:
                    if row[0] is None or int(row[0]) != 0:
                        raise LaneClosed("live debt or unknown live state")
                    if row[1] is not None and row[3] is not None:
                        key = (row[1], int(row[2]))
                        candidates_by_edition.setdefault(key, []).append(
                            (int(row[3]), row[4], row[5], row[6], row[7])
                        )
        last_debt_check = now_fn()

        def probe_order(slug):
            depth = registry.get((slug, years[slug]))
            checked = depth.checked_at if depth is not None else None
            if checked is not None and checked.tzinfo is None:
                checked = checked.replace(tzinfo=timezone.utc)
            return (checked is not None, checked.timestamp() if checked else 0, slug)

        # Pass 1: reserve at most 20% of the run for cheap depth probes.
        probing = True
        for slug in sorted(all_targets, key=probe_order):
            if now_fn() >= probe_deadline:
                break
            year = years[slug]
            if year is None:
                report["waiting"] += 1
                continue
            depth = registry.get((slug, year))
            if not _needs_probe(depth, now_fn()):
                continue
            candidates = candidates_by_edition.get((slug, year), [])
            if not candidates:
                if depth is None:
                    queue_depth(Depth(slug, year, error="waiting for a published played match"))
                report["waiting"] += 1
                continue
            try:
                check()
            except ProbeBudgetExhausted:
                break
            sample_manifest = []
            try:
                event_id = candidates[0][0]
                result = fetch(urls.plays(slug, int(event_id), limit=1))
                sample_manifest = [{"probe": True, "event_id": int(event_id), **_manifest(result)}]
                page = parse_page(result.json_data)
                if page.pages and page.index != 1:
                    raise EspnParseError("depth probe did not return page 1")
                level = deep_level(page.count)
                depth = Depth(slug, year, page.count, level, None, int(event_id),
                              now_fn(), canonical_json(sample_manifest))
                queue_depth(depth)
                report["mapped"] += 1
            except ProbeBudgetExhausted:
                break
            except (LaneClosed, AllOriginsBlocked, DailyCapExceeded):
                raise
            except (EspnParseError, EspnTransportError) as exc:
                report["failed"] += 1
                errors.append(f"{slug}:{year}: {type(exc).__name__}: {exc}")
                if depth is None or depth.deep_level is None:
                    queue_depth(Depth(slug, year, sample_event_id=int(candidates[0][0]),
                                      checked_at=now_fn(), manifest_json=canonical_json(sample_manifest),
                                      error=str(exc)))

        # Pass 2: collect plays/team_stats and players for classified full editions.
        probing = False
        full_slugs = [
            (slug, years[slug]) for slug in all_targets
            if years[slug] is not None and _is_full(registry.get((slug, years[slug])))
        ]
        editions_with_completed = [
            key for key in full_slugs
            if any(row[3] == "completed" for row in candidates_by_edition.get(key, ()))
        ]
        team_stats_summary = (
            _load_team_stats_summary(trino, editions_with_completed)
            if editions_with_completed else {}
        )

        # Determine which full editions actually have Stage 1 work before reading retries.
        stage1_work: dict[tuple[str, int], list[tuple]] = {}
        done_by_edition: dict[tuple[str, int], set[int]] = {}
        match_info_by_edition: dict[tuple[str, int], dict[int, tuple]] = {}
        for slug, year in full_slugs:
            key = (slug, year)
            candidates = candidates_by_edition.get(key, [])
            if not candidates:
                continue
            depth = registry[key]
            match_info_by_edition[key] = {
                row[0]: (row[1], row[2], row[4]) for row in candidates
            }
            completed = [row[0] for row in candidates if row[3] == "completed"]
            upgrade = set()
            if depth.has_xg is True and completed:
                edition_summary = team_stats_summary.get(key, {})
                upgrade = {
                    event_id for event_id in completed
                    if edition_summary.get(event_id, (0, 0, 0, 0))[:2] != (2, 2)
                }
            work = [row for row in candidates if row[3] != "completed" or row[0] in upgrade]
            if work:
                stage1_work[key] = work
            done_by_edition[key] = set(completed)

        all_stage1_retries = (
            load_retries_for_editions(trino, stage1_work.keys(), RETRY_TABLE)
            if stage1_work else {}
        )
        all_player_retries = None

        min_utc = datetime.min.replace(tzinfo=timezone.utc)
        for slug, year in full_slugs:
            key = (slug, year)
            if key not in match_info_by_edition:
                continue
            check()
            depth = registry[key]
            done = done_by_edition[key]
            work = stage1_work.get(key, [])
            if work:
                retries = _normalize_retry_map(all_stage1_retries.get(key, {}))
                work.sort(key=lambda row: (row[0] in retries, retries.get(row[0]) or min_utc, row[0]))
                for event_id, home, away, _, _ in work:
                    retry_after = retries.get(event_id)
                    if retry_after is not None and now_fn() < retry_after:
                        continue
                    check()
                    try:
                        manifest, play_rows = [], []

                        def page_fetch(index):
                            result = fetch(urls.plays(slug, int(event_id), index))
                            manifest.append({"page": index, **_manifest(result)})
                            parsed = parse_page(result.json_data)
                            play_rows.extend((play, _raw_ref(result)) for play in parsed.items)
                            return result.json_data

                        items = collect_plays(page_fetch)
                        if len(items) < 1000:
                            raise EspnParseError("full edition returned incomplete match depth")
                        teams = teams_for(slug, event_id, home, away, manifest)
                        support = xg_support([*items, *(body for body, _ in teams.values())])
                        has_xg = True if depth.has_xg is True or support is True else support
                        if has_xg != depth.has_xg:
                            depth = replace(depth, has_xg=has_xg,
                                            manifest_json=canonical_json([
                                                *json.loads(depth.manifest_json or "[]"),
                                                *({"event_id": int(event_id), **entry} for entry in manifest),
                                            ]))
                            queue_depth(depth)
                        client.flush()  # raw-before-Bronze, including every page
                        check()
                        published = publish_deep(
                            trino=trino, slug=slug, year=year, event_id=int(event_id),
                            plays=play_rows, teams=teams, manifest=manifest, has_xg=has_xg,
                            state_dir=client_state_dir(client), replace_frame=replace_frame,
                        )
                        report["completed"] += int(published)
                        if event_id in retries:
                            pending_retries[(slug, year, int(event_id))] = None
                        done.add(int(event_id))
                        if published:
                            team_stats_summary.setdefault(key, {})[int(event_id)] = (
                                2, 2 if has_xg is True else 0, 2, 0,
                            )
                    except (LaneClosed, AllOriginsBlocked, DailyCapExceeded):
                        pending_retries[(slug, year, int(event_id))] = now_fn() + timedelta(days=1)
                        raise
                    except (EspnParseError, EspnTransportError) as exc:
                        pending_retries[(slug, year, int(event_id))] = now_fn() + timedelta(days=1)
                        report["failed"] += 1
                        errors.append(f"{slug}:{year}:{event_id}: {type(exc).__name__}: {exc}")

            # Players only after every first-stage match of this edition.
            edition_summary = team_stats_summary.get(key, {})
            match_info = match_info_by_edition[key]
            pending_players = [
                event_id for event_id in sorted(done)
                if (stats_row := edition_summary.get(event_id)) is not None
                and (
                    stats_row[2] == 2
                    or (stats_row[3] == 2 and match_info[event_id][2] == "captured")
                )
            ]
            if not pending_players:
                continue
            if all_player_retries is None:
                all_player_retries = load_retries_for_editions(trino, full_slugs, PLAYER_RETRY_TABLE)
            player_retries = _normalize_retry_map(all_player_retries.get(key, {}))
            pending_players.sort(key=lambda event_id: (
                event_id in player_retries, player_retries.get(event_id) or min_utc, event_id,
            ))
            ready_players = [
                event_id for event_id in pending_players
                if (retry_after := player_retries.get(event_id)) is None or now_fn() >= retry_after
            ]
            for start in range(0, len(ready_players), DEEP_PLAYERS_BATCH):
                chunk = ready_players[start : start + DEEP_PLAYERS_BATCH]
                check()
                captured_ids = [eid for eid in chunk if match_info[eid][2] == "captured"]
                lineup_by_event: dict[int, list[dict]] = {}
                if captured_ids:
                    for row in stored_rows(trino, LINEUP_TABLE, delete_filter(slug, year, captured_ids)):
                        lineup_by_event.setdefault(int(row["event_id"]), []).append(row)
                prepared = []
                interrupted: BaseException | None = None
                for event_id in chunk:
                    try:
                        check()
                        depth, item = fetch_players_item(
                            slug, event_id, depth, match_info[event_id],
                            lineup_by_event.get(event_id, []),
                        )
                        prepared.append(item)
                    except (LaneClosed, AllOriginsBlocked, DailyCapExceeded) as exc:
                        interrupted = exc
                        break
                    except (EspnParseError, EspnTransportError) as exc:
                        pending_player_retries[(slug, year, int(event_id))] = now_fn() + timedelta(days=1)
                        report["players_failed"] += 1
                        errors.append(f"{slug}:{year}:{event_id}: players: {type(exc).__name__}: {exc}")
                if prepared:
                    if depth.has_xg is True:
                        prepared = [
                            (eid, r, p, m, True, skip) for eid, r, p, m, _, skip in prepared
                        ]
                    should_publish = (
                        interrupted is None
                        or (
                            isinstance(interrupted, LaneClosed)
                            and str(interrupted) == "deadline"
                            and not history_stopped(stop_file)
                        )
                    )
                    if should_publish:
                        client.flush()  # raw-before-Bronze for every roster and player body
                        if interrupted is None:
                            check()
                        publish_prepared_players(slug, year, prepared, player_retries)
                if interrupted is not None:
                    raise interrupted
    except (LaneClosed, AllOriginsBlocked, DailyCapExceeded) as exc:
        report["reason"] = str(exc)
    finally:
        active_exc = sys.exc_info()[0] is not None
        logger = logging.getLogger(__name__)
        client.before_attempt, client.sleep_fn = previous_check, previous_sleep
        client.gate.admission_check, client.gate.sleep_fn = previous_admission, previous_gate_sleep
        flush_exc: Exception | None = None
        raw_flushed = False
        try:
            client.flush()
            raw_flushed = True
        except Exception as exc:
            if active_exc:
                logger.warning("ESPN deep raw flush failed during unwind: %s", exc, exc_info=True)
            else:
                flush_exc = exc
        if raw_flushed and pending_depths:
            try:
                save_depths(conn, pending_depths.values())
            except Exception as exc:
                if active_exc or flush_exc is not None:
                    logger.warning("ESPN deep depth flush failed: %s", exc, exc_info=True)
                else:
                    flush_exc = exc
        if pending_retries:
            try:
                save_retries(
                    conn,
                    [(s, y, eid, ra) for (s, y, eid), ra in pending_retries.items()],
                    RETRY_TABLE,
                )
            except Exception as exc:
                if active_exc or flush_exc is not None:
                    logger.warning("ESPN deep retry flush failed: %s", exc, exc_info=True)
                else:
                    flush_exc = exc
        if pending_player_retries:
            try:
                save_retries(
                    conn,
                    [(s, y, eid, ra) for (s, y, eid), ra in pending_player_retries.items()],
                    PLAYER_RETRY_TABLE,
                )
            except Exception as exc:
                if active_exc or flush_exc is not None:
                    logger.warning("ESPN deep player retry flush failed: %s", exc, exc_info=True)
                else:
                    flush_exc = exc
        entries = client.ledger[offset:]
        if hasattr(client, "flush_attempts"):
            # A busy lock means a long background MERGE: never spend the deep
            # window waiting; the history publisher sweeps these rows later.
            try:
                client.flush_attempts(conn, blocking=False)
            except Exception as exc:
                if active_exc or flush_exc is not None:
                    logger.warning("ESPN deep attempt flush failed: %s", exc, exc_info=True)
                else:
                    flush_exc = exc
        try:
            flush_journal(conn, journal_rows(entries, run_id=run_id, task_id="run_deep"))
        except Exception as exc:
            if active_exc or flush_exc is not None:
                logger.warning("ESPN deep request journal flush failed: %s", exc, exc_info=True)
            else:
                flush_exc = exc
        if flush_exc is not None and not active_exc:
            raise flush_exc
    players = [entry for entry in entries if entry.endpoint in _PLAYER_ENDPOINTS]
    report.update(
        players_requests=sum(entry.attempts for entry in players),
        players_direct_bytes=sum(entry.direct_bytes for entry in players),
        errors=errors, requests=sum(entry.attempts for entry in entries),
        direct_bytes=sum(entry.direct_bytes for entry in entries),
        retries=sum(max(0, entry.attempts - 1) for entry in entries),
        cache_hits=sum(entry.attempts == 0 and entry.disposition in ("cache_hit", "raw_replay") for entry in entries),
    )
    if attempt_journal is not None:
        attempts = [row for row in attempt_journal.rows(started_at)
                    if row["run_id"] == run_id and row["task_id"] == "run_deep"
                    and row["attempt_id"] not in initial_attempts]
        ledger_complete = len(attempts) == report["requests"]
        report["requests"] = len(attempts)
        report["direct_bytes"] = sum(row["direct_bytes"] for row in attempts)
        players = [row for row in attempts if row["endpoint"] in _PLAYER_ENDPOINTS]
        report["players_requests"] = len(players)
        report["players_direct_bytes"] = sum(row["direct_bytes"] for row in players)
        report["retry_attempts_lower_bound"] = report["retries"]
        report["request_ledger_complete"] = ledger_complete
        if not ledger_complete:
            report["retries"] = None
    completed = report["completed"]
    report["requests_per_completed_match"] = report["requests"] / completed if completed else None
    report["kb_per_completed_match"] = report["direct_bytes"] / 1024 / completed if completed else None
    completed = report["players_completed"]
    report["requests_per_players_match"] = report["players_requests"] / completed if completed else None
    report["kb_per_players_match"] = report["players_direct_bytes"] / 1024 / completed if completed else None
    return report
