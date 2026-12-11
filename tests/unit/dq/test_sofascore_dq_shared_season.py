"""Several native source seasons under one canonical season: the committed-state DQ.

#2468: Copa Paraguay (tournament 13614) is source season 98037 and 95576 under
canonical 2026, and both scopes write their own rows into ``SS-13614/2026``.
Each scope must validate its own rows, and a row under a season the registry
does not map to the canonical season must still fail closed.

The gates are Trino SQL.  To judge them by what they count rather than by their
text, every statement is transpiled to SQLite with sqlglot and run on an
in-memory model of the partition.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3

import pytest
import sqlglot
from sqlglot import exp

from dags.utils import sofascore_dq as dq
from dags.utils.sofascore_dq import ActiveRegistryPartition


LEAGUE, SEASON, TOURNAMENT = "SS-13614", "2026", 13614
FIRST, SECOND, FOREIGN = 98037, 95576, 77777
COPA = (LEAGUE, SEASON, TOURNAMENT, FIRST, SECOND, 51, 16)
CONTRACT = dq.load_coverage_contract()
ENDPOINTS = tuple(CONTRACT["committed_state_dq"]["required_event_endpoints"])
MATCH_TABLES = (
    "sofascore_event_participants", "sofascore_lineups", "sofascore_incidents",
    "sofascore_player_ratings", "sofascore_event_player_stats",
    "sofascore_match_stats", "sofascore_event_shotmap", "sofascore_venue",
    "sofascore_match_capture_status",
)
SEASON_TABLES = (
    "sofascore_league_table", "sofascore_rounds", "sofascore_cup_trees",
    "sofascore_participants", "sofascore_referee_profile", "sofascore_player_universe",
    "sofascore_player_profile", "sofascore_player_season_stats",
)
# Every Bronze table that says which source season wrote a row, except the two
# that carry a season gate of their own (information_schema, 2026-11-28).
LINEAGE_TABLES = (
    "sofascore_league_table", "sofascore_rounds", "sofascore_cup_trees",
    "sofascore_participants", "sofascore_referee_profile",
    "sofascore_event_participants", "sofascore_lineups", "sofascore_incidents",
    "sofascore_player_ratings", "sofascore_event_player_stats",
    "sofascore_match_stats", "sofascore_event_shotmap", "sofascore_venue",
    "sofascore_player_universe", "sofascore_player_profile",
    "sofascore_player_season_stats",
)
SPINE = ("schedule_season_mismatches", "event_season_mismatches", "required_endpoint_completeness")
# The gates a scope had before #2468, in their order.
BASE_GATES = (
    "duplicate_natural_key[ops.sofascore_capture_manifest]",
    *(
        f"{gate}[{table}]"
        for table in CONTRACT["committed_state_dq"]["duplicate_tables"]
        if table.startswith("bronze.")
        for gate in ("duplicate_natural_key", "null_natural_key")
    ),
    "adult_men_gender_tripwire",
    "skeleton_schedule_rows",
    "schedule_season_mismatches",
    "event_season_mismatches",
    "player_ratings_season_mismatches",
    "event_player_stats_season_mismatches",
    "match_stats_season_mismatches",
    "event_shotmap_season_mismatches",
    "player_profile_expected_universe_nonempty",
    "required_endpoint_completeness",
    "schedule_game_id_season_conflicts",
)
_ID_COLUMNS = {
    "player_id", "player_id_canonical", "team_id", "team_key", "round_id",
    "cup_tree_id", "node_id", "requested_referee_id", "shot_id", "incident_id",
    "unique_tournament_id", "sofascore_season_id", "canonical_id",
}


def _sqlite_name(table) -> str:
    return "_".join(str(part) for part in (table.catalog, table.db, table.name) if part)


def _bronze(table: str) -> str:
    return f"iceberg_bronze_{table}"


def _strict_trino_json_extract_scalar(raw_json, path):
    """Emulate Trino's strict RFC-8259 ``json_extract_scalar`` in SQLite.

    SQLite >= 3.45 accepts JSON5 ``NaN``/``Infinity`` tokens in ``->>`` while
    Trino aborts on them and returns ``NULL``.
    """
    if raw_json is None or path is None:
        return None
    text = str(raw_json)
    selector = str(path)
    if not selector.startswith("$."):
        return None

    def _reject_non_rfc8259(_token: str):
        raise ValueError("non-RFC-8259 JSON constant")

    try:
        parsed = json.loads(text, parse_constant=_reject_non_rfc8259)
    except (TypeError, ValueError):
        return None
    current = parsed
    for segment in selector[2:].split("."):
        if not isinstance(current, dict) or segment not in current:
            return None
        current = current[segment]
    if current is None or isinstance(current, (dict, list)):
        return None
    if isinstance(current, bool):
        return "true" if current else "false"
    return str(current)


class Partition:
    """An in-memory model of the Bronze, ops, Silver and Gold tables the gates read."""

    def __init__(self):
        self.sqlite = sqlite3.connect(":memory:")
        self.sqlite.create_function(
            "trino_json_extract_scalar", 2, _strict_trino_json_extract_scalar
        )
        self.columns: dict[str, set[str]] = {}
        self.populated: set[str] = set()

    def _ensure(self, name: str, columns) -> None:
        known = self.columns.setdefault(name, set())
        for column in sorted(set(columns) - known):
            # A gate may not start reading a column the model never filled: that
            # would silently count NULLs instead of modelled rows.
            assert name not in self.populated, f"the model has no values for {name}.{column}"
            if known:
                self.sqlite.execute(f'ALTER TABLE "{name}" ADD COLUMN "{column}"')
            else:
                self.sqlite.execute(f'CREATE TABLE "{name}" ("{column}")')
            known.add(column)

    def _schema(self, sql: str):
        """The physical tables and columns a Trino statement reads."""
        tree = sqlglot.parse_one(sql, read="trino")
        # A CTE reference carries no schema; a physical table always does.
        tables = [table for table in tree.find_all(exp.Table) if table.db]
        by_alias = {table.alias_or_name: table for table in tables}
        for column in tree.find_all(exp.Column):
            if column.table:
                if column.table in by_alias:
                    self._ensure(_sqlite_name(by_alias[column.table]), [column.name])
            elif len(tables) == 1:
                self._ensure(_sqlite_name(tables[0]), [column.name])
        return tree, tables

    def prepare(self, queries) -> None:
        """Create every table and column ``queries`` read, before any row is added."""
        for query in queries:
            self._schema(query.sql)

    def add(self, name: str, rows) -> None:
        rows = [dict(row) for row in rows]
        columns = sorted({column for row in rows for column in row}) or ["league"]
        self._ensure(name, columns)
        if rows:
            names = ", ".join(f'"{column}"' for column in columns)
            marks = ", ".join("?" for _ in columns)
            self.sqlite.executemany(
                f'INSERT INTO "{name}" ({names}) VALUES ({marks})',
                [tuple(row.get(column) for column in columns) for row in rows],
            )
        self.populated.add(name)

    def sqlite_sql(self, sql: str) -> str:
        tree, tables = self._schema(sql)
        for table in tables:
            name = _sqlite_name(table)  # read before the name is flattened
            table.set("catalog", None)
            table.set("db", None)
            table.set("this", exp.to_identifier(name))
        for node in list(tree.find_all(exp.JSONExtractScalar)):
            node.replace(
                exp.Anonymous(
                    this="trino_json_extract_scalar",
                    expressions=[node.this.copy(), node.expression.copy()],
                )
            )
        return tree.sql(dialect="sqlite")

    def observe(self, query):
        row = self.sqlite.execute(self.sqlite_sql(query.sql)).fetchone()
        return None if row is None else row[0]


class SqliteCursor:
    def __init__(self, model: Partition):
        self.model = model
        self.row = None
        self.closed = False

    def execute(self, sql, parameters=None):
        self.row = self.model.sqlite.execute(self.model.sqlite_sql(sql)).fetchone()
        return self

    def fetchone(self):
        return self.row

    def close(self):
        self.closed = True


class SqliteConnection:
    """A DB-API connection whose cursors run each statement on the model."""

    def __init__(self, model: Partition):
        self.model = model
        self.cursors: list[SqliteCursor] = []
        self.closed = False

    def cursor(self):
        cursor = SqliteCursor(self.model)
        self.cursors.append(cursor)
        return cursor

    def close(self):
        self.closed = True


# ------------------------------------------------------------------ the model


def _matches(season: int, count: int, *, base: int = 0) -> list[int]:
    """Distinct game ids; each source season has a band of its own."""
    start = {FIRST: 16_200_000, SECOND: 16_400_000}.get(season, 16_600_000)
    return [start + base + 1_000 + index * 37 for index in range(count)]


def _natural_row(table: str, index: int, match, season) -> dict:
    """One contract-valid row of ``table`` under ``season``; ``index`` tells
    rows of one match apart (player, team, incident, ...)."""
    row: dict = {}
    for column in CONTRACT["tables"][f"bronze.{table}"]["natural_key"]:
        if column == "league":
            row[column] = LEAGUE
        elif column == "season":
            row[column] = SEASON
        elif "match" in column or column == "game_id":
            row[column] = str(match)
        elif column in _ID_COLUMNS:
            row[column] = index + 1
        else:
            row[column] = f"{column}-{index}"
    row["source_season_id"] = str(season)
    return row


def _schedule_row(match: int, season, *, status: str = "finished", **override) -> dict:
    row = _natural_row("sofascore_schedule", 0, match, season)
    row.update(
        game_id=match,  # bigint in Bronze
        season_id=float(season),  # a legacy DOUBLE id column
        status_type=status,
        home_team_name=f"Home {match}",
        away_team_name=f"Away {match}",
        start_timestamp=1_780_000_000 + match % 100_000,
    )
    row.update(override)
    return row


def _event_row(match: int, season, *, lineage=None) -> dict:
    row = _natural_row("sofascore_events", 0, match, lineage or season)
    row["season_id"] = season  # the payload's own season, bigint in Bronze
    return row


def _manifest_rows(season: int, matches, *, status: str = "success") -> list[dict]:
    return [
        {
            "source_tournament_id": str(TOURNAMENT),
            "source_season_id": str(season),
            "target_type": "event",
            "target_id": str(match),
            "endpoint": endpoint,
            "freshness_key": "final",
            "status": status,
            "updated_at": "2026-11-28T10:00:00.000000Z",
            "attempts": 1,
        }
        for match in matches
        for endpoint in ENDPOINTS
    ]


def _bronze_queries(source_season_id=FIRST, shared=(SECOND,)):
    return dq.build_bronze_partition_dq_queries(
        LEAGUE, SEASON, TOURNAMENT, source_season_id,
        shared_source_season_ids=shared, require_complete=True,
        require_player_universe=True,
    )


def _generic_queries(source_season_id=FIRST, shared=(SECOND,)):
    return dq.build_partition_dq_queries(
        LEAGUE, SEASON, TOURNAMENT, source_season_id, shared_source_season_ids=shared
    )


def _shared_partition(first_matches: int = COPA[5], second_matches: int = COPA[6]) -> Partition:
    """``SS-13614/2026`` as read on 2026-11-28: 51 finished matches of source
    season 98037 and 16 of 95576, every one captured under its own source
    season, with season fields, a player universe and its Silver/Gold images.

    A MERGE never leaves two rows under one natural key, so rows of the second
    season get their own team, round and player ids.
    """
    model = Partition()
    model.prepare(
        _bronze_queries() + _bronze_queries(SECOND, (FIRST,)) + _generic_queries()
        + _generic_queries(SECOND, (FIRST,))
    )
    for season, count, offset in ((FIRST, first_matches, 0), (SECOND, second_matches, 50)):
        matches = _matches(season, count)
        model.add(_bronze("sofascore_schedule"), [_schedule_row(match, season) for match in matches])
        model.add(_bronze("sofascore_events"), [_event_row(match, season) for match in matches])
        for table in MATCH_TABLES:
            rows = [_natural_row(table, index, match, season) for index, match in enumerate(matches)]
            if table == "sofascore_match_capture_status":
                for row in rows:
                    row["capture_complete"] = True
            if table == "sofascore_event_participants":
                for row in rows:
                    row["gender"] = "M"
            model.add(_bronze(table), rows)
        for table in SEASON_TABLES:
            model.add(_bronze(table), [
                _natural_row(table, offset + index, matches[index % len(matches)], season)
                for index in range(2)
            ])
        model.add("iceberg_ops_sofascore_capture_manifest", _manifest_rows(season, matches))
    model.add(_bronze("sofascore_rejected_rows"), [{"league": LEAGUE, "season": SEASON}])
    _add_silver_images(model)
    return model


def _add_silver_images(model: Partition) -> None:
    """What the Silver/Gold gates of the generic builder read."""
    universe = sorted({
        row[0] for row in model.sqlite.execute(
            f'SELECT player_id FROM {_bronze("sofascore_player_universe")}'
        )
    })
    match = _matches(FIRST, 1)[0]
    model.add("iceberg_silver_sofascore_player_profile", [
        {"player_id": player, "league": LEAGUE, "season": SEASON} for player in universe
    ])
    model.add("iceberg_silver_sofascore_player_match_aggregate", [
        {"match_id": match, "player_id": player, "league": LEAGUE, "season": SEASON,
         "minutes_played": 90, "rating": 7.5}
        for player in universe
    ])
    model.add("iceberg_silver_xref_match", [{
        "source": "sofascore", "source_id": str(match), "league": LEAGUE,
        "season": SEASON, "canonical_id": 7_000_001,
    }])
    model.add("iceberg_silver_xref_player", [
        {"source": "sofascore", "source_id": str(player), "league": LEAGUE,
         "season": SEASON, "canonical_id": 8_000_000 + player}
        for player in universe
    ])
    model.add("iceberg_gold_fct_lineup", [
        {"match_id": 7_000_001, "player_id": 8_000_000 + player} for player in universe
    ])


def _scope(source_season_id, shared=()) -> dict:
    return {
        "capture_key": LEAGUE, "canonical_season": SEASON, "tournament_id": TOURNAMENT,
        "source_season_id": source_season_id, "shared_source_season_ids": shared,
    }


def _phases(finished_matches: int) -> list[dict]:
    endpoints = finished_matches * len(ENDPOINTS)
    return [{
        "phase": "matches", "status": "success", "errors": [],
        "planned_endpoints": endpoints, "terminal_endpoints": endpoints,
        "rejected_endpoints": 0,
    }]


def _run_scope(model, source_season_id, shared, finished_matches):
    return dq.run_scope_bronze_dq(
        _scope(source_season_id, shared), _phases(finished_matches),
        require_complete=True, connection=SqliteConnection(model),
    )


def _observed(report) -> dict:
    return {item["name"]: item["observed"] for item in report["violations"]}


def _result(report, name):
    return next(item for item in report["results"] if item["name"] == name)


def _unknown_checks() -> set[str]:
    return {f"unknown_source_season_rows[bronze.{table}]" for table in LINEAGE_TABLES}


# ------------------------------------------------------- the shared partition


@pytest.mark.parametrize(
    "source_season_id, other, finished",
    [(FIRST, SECOND, 51), (SECOND, FIRST, 16)],
    ids=["13614/98037", "13614/95576"],
)
def test_both_scopes_pass_the_dq_on_the_shared_partition(source_season_id, other, finished):
    """(i) and (iv): the registry maps 98037 and 95576 to canonical 2026, so each
    scope validates its own rows; the other season's matches are neither debt
    nor a completeness gap of this scope."""
    report = _run_scope(_shared_partition(), source_season_id, (other,), finished)

    assert report["status"] == "success", _observed(report)
    assert report["errors"] == []
    assert report["source_season_id"] == source_season_id
    assert report["shared_source_season_ids"] == [other]
    assert _result(report, "required_endpoint_completeness")["observed"] == 0


@pytest.mark.parametrize(
    "table", ["sofascore_lineups", "sofascore_league_table", "sofascore_player_profile"]
)
def test_a_row_under_a_season_outside_the_registry_fails_the_partition_level_check(table):
    """(ii): the registry lists 98037 and 95576 for canonical 2026; a row that
    names 77777 is foreign wherever it sits."""
    model = _shared_partition()
    model.add(_bronze(table), [
        _natural_row(table, 99, _matches(FIRST, 1, base=900)[0], FOREIGN)
    ])

    failed = _observed(_run_scope(model, FIRST, (SECOND,), 51))

    assert failed == {f"unknown_source_season_rows[bronze.{table}]": 1}


def test_a_foreign_season_on_the_spine_fails_its_own_season_gates():
    model = _shared_partition()
    stray = _matches(FIRST, 1, base=900)[0]
    model.add(_bronze("sofascore_schedule"), [_schedule_row(stray, FOREIGN)])
    model.add(_bronze("sofascore_events"), [_event_row(stray, FOREIGN)])

    failed = _observed(_run_scope(model, FIRST, (SECOND,), 51))

    # Not this scope's capture debt either: the season gate already refuses it.
    assert failed == {"schedule_season_mismatches": 1, "event_season_mismatches": 1}


def test_without_the_registry_entry_both_scopes_fail_on_the_same_partition():
    """(v): the same partition, but the registry lists only 98037 under
    canonical 2026.  Every row of the other season is foreign.  For 13614/98037
    the season gates count exactly what they counted on 2026-11-26 (16 schedule
    rows, 16 events), and 13614/95576 fails from its side with 51 and 51."""
    model = _shared_partition()
    season_gates = ("schedule_season_mismatches", "event_season_mismatches")

    first = _observed(_run_scope(model, FIRST, (), 51))
    second = _observed(_run_scope(model, SECOND, (), 16))

    assert {name: first[name] for name in season_gates} == {
        "schedule_season_mismatches": 16, "event_season_mismatches": 16,
    }
    assert {name: second[name] for name in season_gates} == {
        "schedule_season_mismatches": 51, "event_season_mismatches": 51,
    }
    # The other season's rows are named by the partition-level gate as well.
    assert set(first) == set(second) == set(season_gates) | _unknown_checks()
    lineups = "unknown_source_season_rows[bronze.sofascore_lineups]"
    assert (first[lineups], second[lineups]) == (16, 51)
    assert first["unknown_source_season_rows[bronze.sofascore_league_table]"] == 2
    # The completeness gate speaks for each scope's own finished matches, and
    # those are closed under their own season: the foreign rows are reported
    # once, by the season gates, not again as 80 capture gaps.
    own_gaps = _result(
        _run_scope(model, FIRST, (), 51), "required_endpoint_completeness"
    )["observed"]
    assert own_gaps == 0


def test_completeness_counts_only_the_scope_s_own_finished_matches():
    model = _shared_partition()
    model.sqlite.execute(
        "DELETE FROM iceberg_ops_sofascore_capture_manifest WHERE target_id IN (?, ?)",
        (str(_matches(FIRST, 1)[0]), str(_matches(SECOND, 1)[0])),
    )

    # Each scope reports its own five gaps and none of the other season's.
    assert _observed(_run_scope(model, FIRST, (SECOND,), 51)) == {
        "required_endpoint_completeness": len(ENDPOINTS)
    }
    assert _observed(_run_scope(model, SECOND, (FIRST,), 16)) == {
        "required_endpoint_completeness": len(ENDPOINTS)
    }


def test_an_uncaptured_match_of_the_other_season_is_not_this_scope_s_gap():
    model = _shared_partition()
    model.sqlite.execute(
        "DELETE FROM iceberg_ops_sofascore_capture_manifest WHERE source_season_id = ?",
        (str(SECOND),),
    )

    assert _run_scope(model, FIRST, (SECOND,), 51)["status"] == "success"
    assert _observed(_run_scope(model, SECOND, (FIRST,), 16)) == {
        "required_endpoint_completeness": 16 * len(ENDPOINTS)
    }


def test_an_unfinished_match_is_no_gap_for_any_scope():
    model = _shared_partition()
    for season in (FIRST, SECOND):
        model.add(_bronze("sofascore_schedule"), [
            _schedule_row(match, season, status="notstarted")
            for match in _matches(season, 1, base=500)
        ])

    assert _run_scope(model, FIRST, (SECOND,), 51)["status"] == "success"
    assert _run_scope(model, SECOND, (FIRST,), 16)["status"] == "success"


def test_a_held_match_of_the_own_season_stays_captured_through_the_journal():
    """#1778 is unchanged: a match the source moved away after its schedule row
    was written is held in the journal, and the completeness gate accepts it."""
    model = _shared_partition()
    moved = _matches(FIRST, 1)[0]
    model.sqlite.execute(
        "DELETE FROM iceberg_ops_sofascore_capture_manifest WHERE target_id = ?",
        (str(moved),),
    )
    model.add("iceberg_ops_sofascore_capture_manifest", _manifest_rows(FIRST, [moved], status="schema_error"))
    model.add(_bronze("sofascore_rejected_rows"), [
        {"league": LEAGUE, "season": SEASON, "row_json": json.dumps({"match_id": str(moved)})}
    ])

    assert _run_scope(model, FIRST, (SECOND,), 51)["status"] == "success"


def test_held_match_with_legacy_nan_in_row_json_stays_captured():
    """Legacy rejected_rows serialized bare NaN/Infinity before match_id;
    the completeness gate must still extract match_id and fail closed when it
    does not match."""
    model = _shared_partition()
    moved = _matches(FIRST, 1)[0]
    model.sqlite.execute(
        "DELETE FROM iceberg_ops_sofascore_capture_manifest WHERE target_id = ?",
        (str(moved),),
    )
    model.add(
        "iceberg_ops_sofascore_capture_manifest",
        _manifest_rows(FIRST, [moved], status="schema_error"),
    )
    # Wrong match_id with legacy NaN must still fail closed.
    model.add(_bronze("sofascore_rejected_rows"), [{
        "league": LEAGUE,
        "season": SEASON,
        "row_json": (
            '{"country_alpha2": NaN, "foundation_date_timestamp": Infinity, '
            '"gender": "F", "match_id": "99999999", "z_tail": -Infinity}'
        ),
    }])
    assert _observed(_run_scope(model, FIRST, (SECOND,), 51)) == {
        "required_endpoint_completeness": len(ENDPOINTS),
    }

    # Matching match_id with legacy NaN before and after match_id passes.
    model.add(_bronze("sofascore_rejected_rows"), [{
        "league": LEAGUE,
        "season": SEASON,
        "row_json": (
            '{"country_alpha2": NaN, "foundation_date_timestamp": Infinity, '
            f'"gender": "F", "match_id": "{moved}", "z_tail": -Infinity}}'
        ),
    }])
    assert _run_scope(model, FIRST, (SECOND,), 51)["status"] == "success"


def test_events_whose_lineage_and_payload_disagree_fail_in_a_shared_partition():
    """With one allowed season the gate forced lineage and payload to agree; with
    several that no longer follows from either half, so it is stated."""
    model = _shared_partition()
    stray = _matches(FIRST, 1, base=900)[0]
    model.add(_bronze("sofascore_schedule"), [_schedule_row(stray, FIRST)])
    model.add(_bronze("sofascore_events"), [_event_row(stray, SECOND, lineage=FIRST)])
    model.add("iceberg_ops_sofascore_capture_manifest", _manifest_rows(FIRST, [stray]))

    assert _observed(_run_scope(model, FIRST, (SECOND,), 52)) == {
        "event_season_mismatches": 1
    }


def test_absent_lineage_is_no_evidence_for_the_partition_level_check():
    """Rows written before a table had its lineage column carry no source season.
    They are not a foreign season: counting them would turn about forty
    partitions red at once (census of 2026-11-28)."""
    model = _shared_partition()
    template = _natural_row("sofascore_league_table", 90, _matches(FIRST, 1)[0], FIRST)
    model.add(_bronze("sofascore_league_table"), [
        {**template, "source_season_id": None},
        {**_natural_row("sofascore_league_table", 91, _matches(FIRST, 1)[0], FIRST),
         "source_season_id": "  "},
    ])

    assert _run_scope(model, FIRST, (SECOND,), 51)["status"] == "success"

    model.add(_bronze("sofascore_league_table"), [
        {**_natural_row("sofascore_league_table", 92, _matches(FIRST, 1)[0], FIRST),
         "source_season_id": "not-a-season"}
    ])
    assert _observed(_run_scope(model, FIRST, (SECOND,), 51)) == {
        "unknown_source_season_rows[bronze.sofascore_league_table]": 1
    }


def test_partition_integrity_gates_still_see_the_whole_partition():
    """Duplicate and null natural keys, skeletons and orphaned child rows are
    properties of the partition.  A native season cannot create them and a
    scope must not be blind to the neighbour's, so they are not restricted."""
    model = _shared_partition()
    model.add(_bronze("sofascore_lineups"), [
        _natural_row("sofascore_lineups", 0, _matches(SECOND, 1)[0], SECOND)
    ])

    assert _observed(_run_scope(model, FIRST, (SECOND,), 51)) == {
        "duplicate_natural_key[bronze.sofascore_lineups]": 1
    }


def test_a_null_season_still_fails_closed():
    model = _shared_partition()
    stray = _matches(FIRST, 1, base=900)[0]
    model.add(_bronze("sofascore_schedule"), [_schedule_row(stray, FIRST, season_id=None)])
    model.add("iceberg_ops_sofascore_capture_manifest", _manifest_rows(FIRST, [stray]))

    assert _observed(_run_scope(model, FIRST, (SECOND,), 52)) == {
        "schedule_season_mismatches": 1
    }


# --------------------------------------------------------- how the set travels


def test_scope_hands_its_shared_seasons_to_the_partition(monkeypatch):
    calls = []

    def run(partition, connection, *, contract=None, require_complete=True,
            require_player_universe=True):
        calls.append(partition)
        return {"status": "success", "violations": [], "errors": []}

    monkeypatch.setattr(dq, "run_bronze_partition_dq", run)
    dq.run_scope_bronze_dq(
        _scope(FIRST, (SECOND,)), _phases(5), require_complete=True, connection=object()
    )

    assert calls == [ActiveRegistryPartition(LEAGUE, SEASON, TOURNAMENT, FIRST, (SECOND,))]


def test_a_scope_without_shared_seasons_keeps_the_partition_of_today(monkeypatch):
    calls = []

    def run(partition, connection, *, contract=None, require_complete=True,
            require_player_universe=True):
        calls.append(partition)
        return {"status": "success", "violations": [], "errors": []}

    monkeypatch.setattr(dq, "run_bronze_partition_dq", run)
    bare = {key: value for key, value in _scope(FIRST).items() if key != "shared_source_season_ids"}
    for scope in (bare, _scope(FIRST, ())):
        dq.run_scope_bronze_dq(scope, _phases(5), require_complete=True, connection=object())

    assert calls == [ActiveRegistryPartition(LEAGUE, SEASON, TOURNAMENT, FIRST)] * 2


@pytest.mark.parametrize(
    "shared, message",
    [
        ((FIRST,), "own source season"),
        (("abc",), "positive integer"),
        ((0,), "positive integer"),
        ((-1,), "positive integer"),
        (("95576.0",), "positive integer"),
        ("95576", "sequence"),
        ({"95576": 1}, "sequence"),
    ],
)
def test_a_shared_list_that_is_not_other_positive_integers_is_refused(shared, message):
    with pytest.raises(dq.SofaScoreContractError, match=message):
        dq.run_scope_bronze_dq(
            _scope(FIRST, shared), _phases(5), require_complete=True, connection=object()
        )
    with pytest.raises(ValueError, match=message):
        dq.build_bronze_partition_dq_queries(
            LEAGUE, SEASON, TOURNAMENT, FIRST, shared_source_season_ids=shared
        )


def test_the_same_shared_season_listed_twice_is_one_allowed_season():
    partition = dq._scope_active_registry_partition(_scope(FIRST, (SECOND, str(SECOND))))

    assert partition == ActiveRegistryPartition(LEAGUE, SEASON, TOURNAMENT, FIRST, (SECOND,))


def test_registry_partition_of_the_e3_gate_carries_the_allowed_set():
    """The E3 gate builds the generic queries for active registry partitions; the
    allowed set travels inside the partition, so no caller needs a new argument."""
    model = _shared_partition()
    connection = SqliteConnection(model)

    result = dq.run_committed_partition_dq(
        ActiveRegistryPartition(LEAGUE, SEASON, TOURNAMENT, FIRST, (SECOND,)), connection
    )

    assert result["checks"] == len(_generic_queries())
    assert result["shared_source_season_ids"] == [SECOND]
    assert all(check["passed"] for check in result["results"])
    with pytest.raises(dq.SofaScoreDQViolation, match="schedule_season_mismatches"):
        dq.run_committed_partition_dq(
            ActiveRegistryPartition(LEAGUE, SEASON, TOURNAMENT, FIRST), connection
        )


def _two_season_snapshot(tmp_path):
    """A signed campaign snapshot of Copa Paraguay: tournament 13614 with source
    seasons 98037 and 95576 under canonical 2026."""
    from tests.unit.scrapers.test_sofascore_all_mens_campaign import _snapshot

    document = _snapshot()
    tournament = document["tournaments"][0]
    tournament["unique_tournament_id"] = TOURNAMENT
    tournament["capture_key"] = LEAGUE
    first = tournament["seasons"][0]
    first.update(source_season_id=FIRST, canonical_season=SEASON, season_format="single_year")
    tournament["seasons"].append({**first, "source_season_id": SECOND})
    unsigned = dict(document)
    unsigned.pop("snapshot_id")
    document["snapshot_id"] = hashlib.sha256(json.dumps(
        unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()).hexdigest()
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(document), encoding="utf-8")
    return document, snapshot


def test_the_cycle_runs_the_dq_with_the_seasons_the_scope_loaded(tmp_path, monkeypatch):
    """End to end from the campaign snapshot: ``load_exact_scope`` reads the
    tournament's seasons, the scope cycle hands the scope to the DQ, and the
    report names the seasons the gates accepted."""
    from dags.scripts import run_sofascore_scope_cycle as cycle
    from scrapers.sofascore.all_mens_campaign import load_exact_scope

    document, snapshot = _two_season_snapshot(tmp_path)
    scope = load_exact_scope(snapshot, tournament_id=TOURNAMENT, source_season_id=FIRST)
    assert (scope["capture_key"], scope["canonical_season"], scope["shared_source_season_ids"]) == (
        LEAGUE, SEASON, (SECOND,)
    )
    model = _shared_partition(3, 2)
    endpoints = 3 * len(ENDPOINTS)
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *args, **kwargs: dict(scope))
    monkeypatch.setattr(
        cycle, "render_scope_overlays",
        lambda *args, **kwargs: cycle.ScopeOverlayPaths(
            tmp_path / "tournaments.json", tmp_path / "medallion" / "competitions.yaml"
        ),
    )
    monkeypatch.setattr(cycle, "run_phase", lambda *args, **kwargs: {
        "phase": "matches", "status": "success", "errors": [],
        "planned_endpoints": endpoints, "terminal_endpoints": endpoints,
        "rejected_endpoints": 0,
    })
    monkeypatch.setattr(
        cycle, "run_scope_bronze_dq",
        lambda scope, phases, *, require_complete, **kwargs: dq.run_scope_bronze_dq(
            scope, phases, require_complete=require_complete,
            connection=SqliteConnection(model), **kwargs
        ),
    )
    arguments = [
        "--snapshot", str(snapshot), "--tournament-id", str(TOURNAMENT),
        "--source-season-id", str(FIRST), "--expected-snapshot-id", document["snapshot_id"],
        "--expected-campaign-id", document["campaign_id"], "--phase", "matches",
        "--output-dir", str(tmp_path / "run"), "--output", str(tmp_path / "result.json"),
        "--workload-artifact", str(tmp_path / "artifact.json"),
    ]

    assert cycle.main(arguments) == 0
    result = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert result["status"] == "success"
    assert result["bronze_dq"]["shared_source_season_ids"] == [SECOND]
    assert result["bronze_dq"]["violations"] == []

    # The same scope, if the registry did not list the other season: red.
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *args, **kwargs: {
        key: value for key, value in scope.items() if key != "shared_source_season_ids"
    })
    assert cycle.main(arguments) == 1
    result = json.loads((tmp_path / "result.json").read_text(encoding="utf-8"))
    assert result["status"] == "failed"
    assert "schedule_season_mismatches" in repr(result["errors"])
    assert result["bronze_dq"]["shared_source_season_ids"] == []


# ------------------------------------------------------------------- the SQL


def _mismatch(column: str, season: int) -> str:
    numeric = f"TRY_CAST({column} AS double)"
    return f"{numeric} IS NULL OR {numeric} <> CAST({season} AS double)"


def _outside(column: str, *seasons: int) -> str:
    parts = [_mismatch(column, season) for season in seasons]
    return parts[0] if len(parts) == 1 else " AND ".join(f"({part})" for part in parts)


def _named(queries, name):
    matches = [query for query in queries if query.name == name]
    assert len(matches) == 1, (name, [query.name for query in queries])
    return matches[0]


def test_a_single_season_partition_keeps_the_sql_of_every_gate_it_had():
    """The allowed set of a season that owns its canonical season alone is a
    singleton: the two season gates keep today's SQL byte for byte, the gates
    keep their order, and nothing is added but the partition-level check."""
    plain = [query.name for query in dq.build_bronze_partition_dq_queries(
        LEAGUE, SEASON, TOURNAMENT, FIRST
    )]
    explicit = [query.name for query in dq.build_bronze_partition_dq_queries(
        LEAGUE, SEASON, TOURNAMENT, FIRST, shared_source_season_ids=()
    )]
    sql = {query.name: query.sql for query in dq.build_bronze_partition_dq_queries(
        LEAGUE, SEASON, TOURNAMENT, FIRST
    )}

    assert plain == explicit
    assert [name for name in plain if name not in _unknown_checks()] == list(BASE_GATES)
    assert set(plain) == set(BASE_GATES) | _unknown_checks()
    assert sql["schedule_season_mismatches"] == (
        "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule WHERE league = 'SS-13614' "
        f"AND season = '2026' AND ({_outside('season_id', FIRST)})"
    )
    assert sql["event_season_mismatches"] == (
        "SELECT COUNT(*) FROM iceberg.bronze.sofascore_events WHERE league = 'SS-13614' "
        "AND season = '2026' AND ("
        f"({_outside('source_season_id', FIRST)}) OR ({_outside('season_id', FIRST)}))"
    )


def test_season_gates_accept_every_registry_season_and_no_other():
    queries = {query.name: query.sql for query in _bronze_queries(FIRST, (SECOND,))}

    assert queries["schedule_season_mismatches"] == (
        "SELECT COUNT(*) FROM iceberg.bronze.sofascore_schedule WHERE league = 'SS-13614' "
        f"AND season = '2026' AND ({_outside('season_id', FIRST, SECOND)})"
    )
    assert queries["event_season_mismatches"] == (
        "SELECT COUNT(*) FROM iceberg.bronze.sofascore_events WHERE league = 'SS-13614' "
        "AND season = '2026' AND ("
        f"({_outside('source_season_id', FIRST, SECOND)}) OR "
        f"({_outside('season_id', FIRST, SECOND)}) OR "
        "(TRY_CAST(source_season_id AS double) <> TRY_CAST(season_id AS double)))"
    )
    # The scope's own season comes first and the list is a set, however it is spelled.
    spelled = {query.name: query.sql for query in _bronze_queries(FIRST, (str(SECOND), SECOND))}
    assert spelled == queries


def test_the_partition_level_check_names_its_table_and_counts_only_stated_seasons():
    queries = _bronze_queries(FIRST, (SECOND,))
    names = {query.name for query in queries}
    assert {name for name in names if name.startswith("unknown_source_season_rows[")} == _unknown_checks()
    for table in LINEAGE_TABLES:
        query = _named(queries, f"unknown_source_season_rows[bronze.{table}]")
        assert query.sql == (
            f"SELECT COUNT(*) FROM iceberg.bronze.{table} WHERE league = 'SS-13614' "
            "AND season = '2026' AND source_season_id IS NOT NULL "
            "AND trim(CAST(source_season_id AS varchar)) <> '' "
            f"AND ({_outside('source_season_id', FIRST, SECOND)})"
        )
        assert (query.expected_value, query.comparator) == (0, "eq")
    for spine in ("sofascore_schedule", "sofascore_events", "sofascore_match_capture_status"):
        assert f"unknown_source_season_rows[bronze.{spine}]" not in names
    single = _named(
        _bronze_queries(FIRST, ()), "unknown_source_season_rows[bronze.sofascore_lineups]"
    )
    assert single.sql.endswith(f"AND ({_mismatch('source_season_id', FIRST)})")


def test_the_completeness_gate_expects_only_the_scope_s_own_finished_matches():
    own = f"NOT ({_mismatch('s.season_id', FIRST)})"
    for queries in (_bronze_queries(FIRST, (SECOND,)), _generic_queries(FIRST, (SECOND,))):
        sql = _named(queries, "required_endpoint_completeness").sql
        assert (
            "s.league = 'SS-13614' AND s.season = '2026' AND s.status_type = 'finished' "
            f"AND {own})"
        ) in sql
        assert "source_season_id = '98037'" in sql  # the scope's manifest, as before
    # The other season's manifest never stands in for this scope's.
    assert "source_season_id = '95576'" not in _named(
        _bronze_queries(FIRST, (SECOND,)), "required_endpoint_completeness"
    ).sql
