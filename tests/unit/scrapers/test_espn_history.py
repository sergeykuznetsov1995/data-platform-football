"""History lane of the ESPN contour on recorded answers (#1509).

Core lists are the bodies recorded 28.09 for this task (eng.1 2015: seasons,
season, one type over four pages of ``limit=100``; UCL 2010: the eight types
missing next to the recorded group stage) and 24.09 (UCL season 2010 with nine
types, group stage events).  Summary bodies are recorded ones; a season of
hundreds of matches reuses one recorded Summary of that season under each
listed event id (header ids rewritten).  No network, no Trino: the fake
client of the wave test serves bodies by address and keeps what it served as
its raw store; the queue lives in DuckDB, bronze in the in-memory Trino.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import json
import re

import pytest

from scrapers.espn import history, urls
from scrapers.espn.denominator import Denominator, load_denominator
from scrapers.espn.models import AgeClass, Competition, Edition, Gender
from scrapers.espn.schedule_parser import parse_scoreboards, schedule_row_from_header
from scrapers.espn.transport_contracts import HttpStatusError, LaneClosed
from scrapers.espn.wave import _UNKNOWN
from tests.unit.scrapers.test_espn_probes import PROBES
from tests.unit.scrapers.test_espn_wave import FakeClient, WaveTrino, _key, _matches, _req_key

pytestmark = pytest.mark.unit

NOW = datetime(2026, 9, 28, 12, 0, tzinfo=timezone.utc)
ENG_2015_PAGES = [PROBES / f"type_events_eng1_2015_t1_p{page}.json" for page in (1, 2, 3, 4)]
_REF = re.compile(r"/events/(\d+)\?")


def _ids(*paths) -> list[int]:
    return [
        int(_REF.search(item["$ref"])[1])
        for path in paths
        for item in json.loads(path.read_bytes())["items"]
    ]


# Parts of a Summary no history assertion reads; a "light" template drops
# them so that the runner tests of hundreds of matches stay quick.
_HEAVY = ("rosters", "commentary", "news", "standings", "lastFiveGames", "seasonseries", "leaders", "article")


@lru_cache(maxsize=None)
def _template(name: str, light: bool) -> dict:
    body = json.loads((PROBES / name).read_bytes())
    return {key: value for key, value in body.items() if not (light and key in _HEAVY)}


def _summary_as(template: str, event_id: int, light: bool = False) -> bytes:
    body = _template(template, light)
    header = body["header"]
    competition = {**header["competitions"][0], "id": str(event_id)}
    return json.dumps(
        {**body, "header": {**header, "id": str(event_id), "competitions": [competition]}}
    ).encode()


class Bodies(dict):
    """Recorded bodies by address; a Summary of a listed id from its template."""

    def __init__(self, summaries: dict[str, str], *, light: bool = False, **bodies) -> None:
        super().__init__(bodies)
        self.summaries = summaries
        self.light = light
        # Served for any other address when set (an error for every other slug).
        self.otherwise = None

    def __missing__(self, key: str):
        match = re.search(r"/soccer/([^/]+)/summary\?event=(\d+)$", key)
        if (match is None or match[1] not in self.summaries) and self.otherwise is not None:
            return self.otherwise
        if match is None or match[1] not in self.summaries:
            raise KeyError(key)
        return _summary_as(self.summaries[match[1]], int(match[2]), self.light)


class HistoryClient(FakeClient):
    """Counts what reached the network; ``hook`` runs before each download."""

    def __init__(self, responses) -> None:
        super().__init__(responses)
        self.network: list[str] = []
        self.hook = None

    def fetch_json(self, url, endpoint, params=None, *, force_refresh=False):
        key = _key(url, params)
        if force_refresh or key not in self.stored:
            if self.hook is not None:
                self.hook(key)
            self.network.append(key)
        return super().fetch_json(url, endpoint, params, force_refresh=force_refresh)


class HistoryTrino(WaveTrino):
    """In-memory bronze answering the live debt and the duplicate lookup too."""

    def __init__(self, debt: int = 0) -> None:
        super().__init__()
        self.debt = debt

    def execute_query(self, sql, params=None):
        if sql.startswith("UPDATE"):
            owner, slug, year = params
            ids = {int(item) for item in re.search(r"IN \(([\d, ]+)\)", sql)[1].split(", ")}
            for row in self.tables["espn_match"]:
                if (row["competition_slug"], row["season_year"]) == (slug, year) and row["event_id"] in ids:
                    row["duplicate_of"] = owner
            return [[len(ids)]]
        if sql.startswith("WITH scanned AS (") and "LEFT JOIN relevant ON true" in sql:
            from scrapers.espn.wave import _MATCH_COLUMNS

            self.queries.append(sql)
            slug, year = params[0], int(params[1])
            ids = {int(item) for item in re.search(r"event_id IN \(([\d, ]+)\)", sql)[1].split(", ")}
            matched = [
                row
                for row in self._rows()
                if row["event_id"] in ids
                and (
                    (row["competition_slug"], row["season_year"]) == (slug, year)
                    or row["duplicate_of"] is None
                )
            ]
            if not matched:
                return [[self.debt, *[None for _ in _MATCH_COLUMNS]]]
            return [[self.debt, *[row[col] for col in _MATCH_COLUMNS]] for row in matched]
        if "AS debt" in sql:
            self.queries.append(sql)
            return [[self.debt]]
        if "duplicate_of IS NULL AND event_id IN" in sql:
            slug, year = params
            ids = {int(item) for item in re.search(r"IN \(([\d, ]+)\)", sql)[1].split(", ")}
            return [
                [row["event_id"], row["competition_slug"], row["season_year"]]
                for row in self._rows()
                if row["event_id"] in ids
                and row["duplicate_of"] is None
                and (row["competition_slug"], row["season_year"]) != (slug, year)
            ]
        return super().execute_query(sql, params)


@pytest.fixture()
def conn():
    duckdb = pytest.importorskip("duckdb")
    connection = duckdb.connect(":memory:")
    connection.execute("ATTACH ':memory:' AS iceberg")
    history.ensure_queue_table(connection)
    return connection


def _eng_2015(light: bool = True, **extra) -> Bodies:
    bodies = {
        _req_key(urls.league_seasons("eng.1", limit=100)): (PROBES / "seasons_eng1_limit100.json").read_bytes(),
        _req_key(urls.season("eng.1", 2015)): (PROBES / "season_eng1_2015.json").read_bytes(),
    }
    for page, path in enumerate(ENG_2015_PAGES, start=1):
        bodies[_req_key(urls.type_events("eng.1", 2015, 1, page, limit=100))] = path.read_bytes()
    bodies.update(extra)
    return Bodies({"eng.1": "summary_eng1_2015_422285.json"}, light=light, **bodies)


def _denominator_with(**current_years) -> Denominator:
    """The checked-in registry with some ``current_season_year`` overridden."""

    rows = dict(load_denominator().rows)
    for slug, year in current_years.items():
        rows[slug] = replace(rows[slug], current_season_year=year)
    return Denominator(rows)


def _run(client, trino, conn, *, scope=(("eng.1", 2015),), stop_file=None, now=NOW, budget=30,
         denominator=None):
    return history.run_history(
        client=client,
        trino=trino,
        conn=conn,
        denominator=denominator if denominator is not None else load_denominator(),
        scope=scope,
        run_id="r1",
        deadline=now + timedelta(minutes=budget),
        stop_file=stop_file,
        now_fn=lambda: now,
    )


def _queue(conn) -> dict:
    return history.load_queue(conn)


def _run_rows(conn) -> list:
    return conn.execute(
        "SELECT state, matches, failed, last_error FROM iceberg.ops.espn_history_queue_v1 "
        "WHERE slug = '(run)'"
    ).fetchall()


def _summaries(client) -> list[str]:
    return [key for key in client.network if "/summary?" in key]


# ------------------------------------------------------------------ header


def test_schedule_row_from_header_equals_the_scoreboard_row_of_the_same_match() -> None:
    edition = Edition(2005, "2005-06", date(2005, 7, 1), date(2006, 6, 30), True, _UNKNOWN)
    competition = Competition(
        700, "eng.1", "English Premier League", Gender.MALE, AgeClass.SENIOR, True, (edition,)
    )
    scoreboard = {
        row.event_id: row
        for row in parse_scoreboards(
            (PROBES / "scoreboard_eng1_20050813_postponed.json").read_bytes(),
            competition=competition,
            edition=edition,
            query_start=date(2005, 8, 13),
            query_end=date(2005, 8, 13),
        )
    }[184188]

    header = schedule_row_from_header(
        (PROBES / "summary_eng1_2005.json").read_bytes(), competition=competition, edition=edition
    )

    assert header.status == "STATUS_FULL_TIME" and header.venue_id == 253
    assert header.attendance_value == 38610 and header.kickoff_confirmed
    for name in scoreboard.__slots__:
        if name != "extra_json":
            assert getattr(header, name) == getattr(scoreboard, name), name


def test_header_of_another_season_is_an_error_not_a_skipped_match() -> None:
    edition = Edition(2006, "2006-07", date(2006, 7, 1), date(2007, 6, 30), True, _UNKNOWN)
    competition = Competition(700, "eng.1", "EPL", Gender.MALE, AgeClass.SENIOR, True, (edition,))
    with pytest.raises(ValueError, match="outside 700:2006"):
        schedule_row_from_header(
            (PROBES / "summary_eng1_2005.json").read_bytes(),
            competition=competition,
            edition=edition,
        )


# ------------------------------------------------------------------ scope


def test_scope_file_and_the_ten_past_seasons() -> None:
    # #1512: after #1511 tier-A acceptance, history_scope.json opens all
    # Denominator.targets() for the 10-year past window (empty allow list).
    assert history.load_scope() == ()
    assert history.history_years(range(2001, 2027), 2026) == tuple(range(2025, 2015, -1))
    # A national-team tournament: the editions of the last ten years.
    assert history.history_years([2010, 2014, 2018, 2022, 2026], 2026) == (2022, 2018)


# ------------------------------------------------------------------ runs


def test_league_with_one_type_over_four_pages_is_written_whole(conn) -> None:
    client, trino = HistoryClient(_eng_2015(light=False)), HistoryTrino()

    run = _run(client, trino, conn)

    listed = _ids(*ENG_2015_PAGES)
    assert len(listed) == len(set(listed)) == 380
    assert run.reason == history.IDLE and run.matches == 380 and run.failed == 0
    # PyIceberg batch size (160 matches) writes 380 matches in 3 batches.
    assert run.batches == 3 and history.BATCH_MATCHES == 160
    rows = _matches(trino)
    assert set(rows) == set(listed)
    assert all(row["disposition"] == "captured" and row["season_year"] == 2015 for row in rows.values())
    assert all(row["duplicate_of"] is None for row in rows.values())
    queue = _queue(conn)
    assert queue[("eng.1", 0, 0)].state == history.DONE and queue[("eng.1", 0, 0)].matches == 1
    type_row = queue[("eng.1", 2015, 1)]
    assert (type_row.state, type_row.matches, type_row.done, type_row.failed) == ("done", 380, 380, 0)
    assert ("eng.1", 2015, 0) not in queue  # the season row became its type rows
    # seasons + season + 4 pages + one Summary per match: ~1 request per match.
    assert len(client.network) == 1 + 1 + 4 + 380
    assert any("page=4" in key and "limit=100" in key for key in client.network)
    assert _run_rows(conn) == [("idle", 380, 0, None)]


def test_type_run_builds_the_edition_from_the_season_types(conn, monkeypatch) -> None:
    # #2108: the EditionState of a type run carries the season's stages, so
    # every Summary of the batch is matched against them. No live IO: the
    # recorded bodies answer the run, the spy watches the context build.
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    states = []
    real_build = history.build_competition

    def spy(row, state):
        states.append(state)
        return real_build(row, state)

    monkeypatch.setattr(history, "build_competition", spy)

    run = _run(client, trino, conn)

    assert run.matches == 380 and run.failed == 0
    (state,) = states
    core, types = history.parse_season(
        json.loads((PROBES / "season_eng1_2015.json").read_bytes())
    )
    assert types
    assert state.types == types
    assert (state.competition_slug, state.year, state.display_name) == (
        "eng.1", 2015, core.display_name,
    )
    assert (state.start, state.end) == (core.start, core.end)


def test_repeat_of_a_closed_season_makes_no_network_request(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    _run(client, trino, conn)
    before = len(client.network)
    # The queue forgets the season and bronze loses it: everything comes back
    # from the raw store (season closed 01.06.2016).
    conn.execute("DELETE FROM iceberg.ops.espn_history_queue_v1 WHERE season_year = 2015")
    history.save_rows(conn, [history.QueueRow("eng.1", 2015, 0, history.PENDING)])
    trino.tables = {name: [] for name in trino.tables}

    run = _run(client, trino, conn)

    assert run.matches == 380 and len(client.network) == before
    # And a third run finds nothing to do and reads nothing.
    assert _run(client, trino, conn).matches == 0 and len(client.network) == before


def test_interrupted_batch_continues_without_downloading_again(conn, tmp_path) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    stop = tmp_path / "history.off"

    def hook(key: str) -> None:
        if len(_summaries(client)) == 149:
            stop.touch()

    client.hook = hook
    first = _run(client, trino, conn, stop_file=stop)

    assert first.reason == history.STOPPED and first.matches == 150
    assert len(_matches(trino)) == 150
    row = _queue(conn)[("eng.1", 2015, 1)]
    assert (row.state, row.done, row.attempts) == ("listed", 150, 0)

    stop.unlink()
    client.hook = None
    second = _run(client, trino, conn, stop_file=stop)

    assert second.reason == history.IDLE and second.matches == 230
    assert len(_matches(trino)) == 380
    assert len(_summaries(client)) == len(set(_summaries(client))) == 380
    assert _queue(conn)[("eng.1", 2015, 1)].state == history.DONE


def test_stop_file_before_the_run_reads_nothing(conn, tmp_path) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    stop = tmp_path / "history.off"
    stop.touch()

    run = _run(client, trino, conn, stop_file=stop)

    assert run.reason == history.STOPPED and client.network == [] and _queue(conn) == {}
    assert _run_rows(conn)[0][0] == "stopped"


def test_live_debt_ends_the_run_before_any_request(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino(debt=2)

    run = _run(client, trino, conn)

    assert run.reason == history.LIVE_DEBT and "2 live match" in run.detail
    assert client.network == [] and trino.tables["espn_match"] == []
    assert any("AS debt" in sql and "'eng.1'" in sql for sql in trino.queries)


def test_debt_appearing_between_batches_ends_the_run(conn, monkeypatch) -> None:
    monkeypatch.setattr(history, "BATCH_MATCHES", 100)
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    def hook(key: str) -> None:
        if len(_summaries(client)) == 150:
            trino.debt = 1

    client.hook = hook
    run = _run(client, trino, conn)

    assert run.reason == history.LIVE_DEBT and run.matches == 200 and run.batches == 2
    assert _queue(conn)[("eng.1", 2015, 1)].done == 200


def test_lane_closed_ends_the_run_cleanly_after_writing_what_it_has(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    def hook(key: str) -> None:
        if len(_summaries(client)) == 50:
            raise LaneClosed("ESPN history lane is frozen")

    client.hook = hook
    run = _run(client, trino, conn)

    assert run.reason == history.LANE_CLOSED and run.matches == 50
    assert len(_matches(trino)) == 50
    assert _run_rows(conn)[0][0] == "lane_closed"


def test_budget_ends_the_run(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    run = _run(client, trino, conn, budget=0)

    assert run.reason == history.BUDGET and client.network == []


def test_failed_match_is_red_tried_once_more_then_stays_red(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    broken = _req_key(urls.summary("eng.1", listed[7]))
    client = HistoryClient(_eng_2015(**{broken: HttpStatusError(404, "not found")}))
    trino = HistoryTrino()

    first = _run(client, trino, conn)

    assert first.matches == 379 and first.failed == 1
    row = _queue(conn)[("eng.1", 2015, 1)]
    assert (row.state, row.done, row.failed, row.attempts) == ("red", 379, 1, 1)
    assert str(listed[7]) in row.last_error

    second = _run(client, trino, conn)
    assert second.matches == 0 and second.failed == 1
    assert _summaries(client).count(broken) == 2  # only the failed match again
    assert _queue(conn)[("eng.1", 2015, 1)].attempts == 2
    third = _run(client, trino, conn)
    assert third.failed == 0 and _summaries(client).count(broken) == 2


# ------------------------------------------------------------------ cup


def _ucl_2010(type9_extra: int | None = None) -> Bodies:
    bodies = {
        _req_key(urls.league_seasons("uefa.champions", limit=100)): (PROBES / "seasons_uefa.champions.json").read_bytes(),
        _req_key(urls.season("uefa.champions", 2010)): (PROBES / "season_uefa.champions_2010.json").read_bytes(),
        # Recorded with limit=1000: 96 events, one page either way.
        _req_key(urls.type_events("uefa.champions", 2010, 5, limit=100)): (PROBES / "core_events_ucl_2010_type5.json").read_bytes(),
    }
    for type_id in (1, 2, 3, 4, 6, 7, 8, 9):
        bodies[_req_key(urls.type_events("uefa.champions", 2010, type_id, limit=100))] = (
            PROBES / f"type_events_uefa.champions_2010_t{type_id}.json"
        ).read_bytes()
    if type9_extra is not None:
        key = _req_key(urls.type_events("uefa.champions", 2010, 9, limit=100))
        body = json.loads(bodies[key])
        body["items"].append({"$ref": body["items"][0]["$ref"].replace("316520", str(type9_extra))})
        body["count"] = len(body["items"])
        bodies[key] = json.dumps(body).encode()
    return Bodies({"uefa.champions": "summary_ucl_2010.json"}, light=True, **bodies)


def _ucl_ids() -> list[int]:
    return _ids(
        PROBES / "core_events_ucl_2010_type5.json",
        *(PROBES / f"type_events_uefa.champions_2010_t{t}.json" for t in (1, 2, 3, 4, 6, 7, 8, 9)),
    )


def test_cup_with_nine_types_is_the_union_of_its_types(conn) -> None:
    ids = _ucl_ids()
    semi_final = _ids(PROBES / "type_events_uefa.champions_2010_t8.json")[0]
    client, trino = HistoryClient(_ucl_2010(type9_extra=semi_final)), HistoryTrino()

    run = _run(client, trino, conn, scope=(("uefa.champions", 2010),))

    assert len(ids) == len(set(ids)) == 213
    assert run.reason == history.IDLE and run.matches == 213
    assert set(_matches(trino)) == set(ids)
    queue = _queue(conn)
    types = {key[2]: row for key, row in queue.items() if key[:2] == ("uefa.champions", 2010)}
    assert sorted(types) == list(range(1, 10))
    assert all(row.state == history.DONE for row in types.values())
    # The semi-final listed again under the final is written once, by type 8.
    assert types[9].matches == 1 and types[8].matches == 4
    assert _summaries(client).count(_req_key(urls.summary("uefa.champions", semi_final))) == 1


def test_event_already_held_by_another_tournament_becomes_a_duplicate(conn) -> None:
    ids = _ucl_ids()
    client, trino = HistoryClient(_ucl_2010()), HistoryTrino()
    _run(client, trino, conn, scope=(("uefa.champions", 2010),))
    qualifier = _qual_2010(client)

    run = _run(client, trino, conn, scope=(("uefa.champions_qual", 2010),))

    rows = [row for row in trino._rows() if row["event_id"] == qualifier]
    assert run.matches == 1 and len(rows) == 2
    by_slug = {row["competition_slug"]: row["duplicate_of"] for row in rows}
    assert by_slug == {"uefa.champions": None, "uefa.champions_qual": "uefa.champions:2010"}
    assert len(_matches(trino)) == len(ids)


# ------------------------------------------------------------------ depth


def _one_match_season(slug: str, year: int, event_id: int, template: str, start: str, end: str) -> Bodies:
    """A season of one type and one event (list shapes of the recorded bodies)."""

    seasons = {"count": 1, "pageIndex": 1, "pageSize": 100, "pageCount": 1, "items": [
        {"$ref": f"http://sports.core.api.espn.com/v2/sports/soccer/leagues/{slug}/seasons/{year}?lang=en&region=us"}]}
    season = {"year": year, "displayName": f"{slug} {year}", "startDate": start, "endDate": end,
              "types": {"count": 1, "pageIndex": 1, "pageSize": 25, "pageCount": 1, "items": [
                  {"$ref": f"http://sports.core.api.espn.com/v2/sports/soccer/leagues/{slug}/seasons/{year}/types/1?lang=en&region=us", "id": "1", "name": "Regular Season", "startDate": start, "endDate": end}]}}
    events = {"count": 1, "pageIndex": 1, "pageSize": 100, "pageCount": 1, "items": [
        {"$ref": f"http://sports.core.api.espn.com/v2/sports/soccer/leagues/{slug}/events/{event_id}?lang=en&region=us"}]}
    return Bodies({}, **{
        _req_key(urls.league_seasons(slug, limit=100)): json.dumps(seasons).encode(),
        _req_key(urls.season(slug, year)): json.dumps(season).encode(),
        _req_key(urls.type_events(slug, year, 1, limit=100)): json.dumps(events).encode(),
        _req_key(urls.summary(slug, event_id)): (PROBES / template).read_bytes(),
    })


@pytest.mark.parametrize(
    ("slug", "year", "event_id", "template", "window", "lineup", "stats"),
    [
        # 2005: no formations, 10-11 team statistics of 28 — captured, not malformed.
        ("eng.1", 2005, 184188, "summary_eng1_2005.json",
         ("2005-07-01T04:00Z", "2006-06-01T03:59Z"), "captured", "captured"),
        # World Cup 2010: empty lineups next to full team statistics.
        ("fifa.world", 2010, 264031, "summary_fifaworld_2010.json",
         ("2010-06-01T04:00Z", "2010-07-20T03:59Z"), "valid_empty", "captured"),
    ],
)
def test_old_seasons_are_parsed_leniently(conn, slug, year, event_id, template, window, lineup, stats) -> None:
    client, trino = HistoryClient(_one_match_season(slug, year, event_id, template, *window)), HistoryTrino()

    run = _run(client, trino, conn, scope=((slug, year),))

    row = _matches(trino)[event_id]
    assert run.matches == 1 and run.failed == 0
    assert row["disposition"] != "source_malformed"
    assert (row["lineup_state"], row["team_stats_state"]) == (lineup, stats)


def _qual_2010(client) -> int:
    """uefa.champions_qual 2010 of one type listing the first qualifier of UCL 2010."""

    qualifier = _ids(PROBES / "type_events_uefa.champions_2010_t2.json")[0]
    season = json.loads((PROBES / "season_uefa.champions_2010.json").read_bytes())
    season["types"] = {**season["types"], "count": 1, "pageSize": 1, "items": season["types"]["items"][1:2]}
    events = json.loads((PROBES / "type_events_uefa.champions_2010_t2.json").read_bytes())
    events["items"], events["count"] = events["items"][:1], 1
    client.responses.update(
        {
            _req_key(urls.league_seasons("uefa.champions_qual", limit=100)): (PROBES / "seasons_uefa.champions.json").read_bytes().replace(b"uefa.champions/", b"uefa.champions_qual/"),
            _req_key(urls.season("uefa.champions_qual", 2010)): json.dumps(season).encode(),
            _req_key(urls.type_events("uefa.champions_qual", 2010, 2, limit=100)): json.dumps(events).encode(),
        }
    )
    client.responses.summaries["uefa.champions_qual"] = "summary_ucl_2010.json"
    return qualifier


def test_main_competition_written_after_its_qualifying_takes_the_match_over(conn) -> None:
    client, trino = HistoryClient(_ucl_2010()), HistoryTrino()
    qualifier = _qual_2010(client)
    _run(client, trino, conn, scope=(("uefa.champions_qual", 2010),))

    _run(client, trino, conn, scope=(("uefa.champions", 2010),))

    rows = {row["competition_slug"]: row["duplicate_of"] for row in trino._rows() if row["event_id"] == qualifier}
    assert rows == {"uefa.champions": None, "uefa.champions_qual": "uefa.champions:2010"}


def test_stored_pre_match_summary_of_a_closed_season_is_downloaded_again(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    key = _req_key(urls.summary("eng.1", listed[0]))
    stub = json.loads(_summary_as("summary_eng1_2015_422285.json", listed[0], light=True))
    stub["header"]["competitions"][0]["status"]["type"]["name"] = "STATUS_SCHEDULED"
    client.stored[key] = json.dumps(stub).encode()  # what the live lane stored before kickoff

    run = _run(client, trino, conn)

    assert run.matches == 380 and key in client.network
    assert _matches(trino)[listed[0]]["status"] == "STATUS_FULL_TIME"


def test_queue_follows_the_scope_file(conn) -> None:
    bodies = _eng_2015()
    for year in range(2016, 2026):  # the other past seasons fail: their rows turn red
        bodies[_req_key(urls.season("eng.1", year))] = HttpStatusError(503, "busy")
    client, trino = HistoryClient(bodies), HistoryTrino()
    _run(client, trino, conn)
    before = len(client.network)

    # An empty allow: every past season of the last ten years joins the queue
    # (the season lists of the other target slugs fail here: red inventories).
    bodies.otherwise = HttpStatusError(503, "busy")
    wide = _run(client, trino, conn, scope=())

    queue = _queue(conn)
    assert queue[("eng.1", 0, history.ALL_SEASONS)].matches == 10
    assert {key[1] for key in queue if key[0] == "eng.1" and key[1]} == set(range(2015, 2026))
    assert all(queue[("eng.1", year, 0)].state == history.RED for year in range(2016, 2026))
    assert wide.reason == history.IDLE
    assert queue[("ger.2", 0, history.ALL_SEASONS)].state == history.RED
    # Back to the narrow allow: the red seasons outside it are not tried again.
    after = len(client.network)
    _run(client, trino, conn)
    assert len(client.network) == after and after > before
    assert queue[("eng.1", 2015, 1)].state == history.DONE


def test_allowed_season_core_does_not_list_is_a_red_season(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    run = _run(client, trino, conn, scope=(("eng.1", 1990), ("eng.1", 1991)))

    queue = _queue(conn)
    assert run.matches == 0 and queue[("eng.1", 0, 0)].state == history.DONE
    for year in (1990, 1991):
        assert queue[("eng.1", year, 0)].state == history.RED
        assert queue[("eng.1", year, 0)].attempts == history.MAX_ATTEMPTS
    assert len(client.network) == 1  # the season list only


def _stub(event_id: int, status: str = "STATUS_SCHEDULED") -> bytes:
    body = json.loads(_summary_as("summary_eng1_2015_422285.json", event_id, light=True))
    body["header"]["competitions"][0]["status"]["type"]["name"] = status
    return json.dumps(body).encode()


def test_match_still_not_terminal_keeps_its_type_red(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    key = _req_key(urls.summary("eng.1", listed[3]))
    client = HistoryClient(_eng_2015(**{key: _stub(listed[3])}))
    client.stored[key] = _stub(listed[3])
    trino = HistoryTrino()

    first = _run(client, trino, conn)

    assert first.matches == 380 and first.failed == 1 and key in client.network
    row = _queue(conn)[("eng.1", 2015, 1)]
    assert (row.state, row.done, row.failed, row.attempts) == ("red", 379, 1, 1)
    assert "STATUS_SCHEDULED is not terminal" in row.last_error
    assert _matches(trino)[listed[3]]["lineup_state"] == "pending"

    second = _run(client, trino, conn)
    assert second.matches == 1 and client.network.count(key) == 2
    assert _queue(conn)[("eng.1", 2015, 1)].attempts == 2


def test_open_season_downloads_even_a_stored_final(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    key = _req_key(urls.summary("eng.1", listed[0]))
    client.stored[key] = _stub(listed[0], "STATUS_FULL_TIME")

    # 20.05.2016: the season ends 01.06.2016, it is still open.
    run = _run(client, trino, conn, now=datetime(2016, 5, 20, 12, tzinfo=timezone.utc))

    assert run.matches == 380 and key in client.network
    assert len(client.network) == 1 + 1 + 4 + 380


# ------------------------------------------------------ #2190 red seasons


def _denominator_eng_current(year: int) -> Denominator:
    return _denominator_with(**{"eng.1": year})


def test_closed_current_allowed_season_is_collected(conn) -> None:
    # The registry still says current=2015 while the season ended 01.06.2016:
    # an explicitly allowed current season whose core is closed is history.
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    run = _run(client, trino, conn, denominator=_denominator_eng_current(2015))

    assert run.matches == 380 and run.failed == 0
    assert _queue(conn)[("eng.1", 2015, 1)].state == history.DONE


def test_bug_reading_current_core_season_propagates_without_a_red_row(conn) -> None:
    # A programming error inside the closed-current admission check must reach
    # the caller: a broad catch would hide it as a permanent red season.
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    def hook(key: str) -> None:
        if key == _req_key(urls.season("eng.1", 2015)):
            raise RuntimeError("programming bug")

    client.hook = hook
    with pytest.raises(RuntimeError, match="programming bug"):
        _run(client, trino, conn, denominator=_denominator_eng_current(2015))

    assert all(row.state != history.RED for row in _queue(conn).values())


def test_active_current_allowed_season_is_not_collected(conn) -> None:
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()

    # 20.05.2016: the season ends 01.06.2016, the current season is still open.
    run = _run(
        client,
        trino,
        conn,
        denominator=_denominator_eng_current(2015),
        now=datetime(2016, 5, 20, 12, tzinfo=timezone.utc),
    )

    row = _queue(conn)[("eng.1", 2015, 0)]
    assert run.matches == 0
    assert (row.state, row.attempts) == (history.RED, history.MAX_ATTEMPTS)
    assert "current 2015" in row.last_error


def _stub_recovered(event_id: int, home_periods=(3, 1), away_periods=(0, 0)) -> bytes:
    """STATUS_SCHEDULED with NULL scores but the full evidence of the final."""

    body = json.loads(_summary_as("summary_eng1_2015_422285.json", event_id, light=True))
    competition = body["header"]["competitions"][0]
    competition["status"]["type"]["name"] = "STATUS_SCHEDULED"
    periods = {"home": home_periods, "away": away_periods}
    totals = {name: sum(values) for name, values in periods.items()}
    for side in competition["competitors"]:
        name = side["homeAway"]
        side.pop("score", None)
        side["linescores"] = [{"displayValue": str(value)} for value in periods[name]]
        side["winner"] = totals[name] > totals["away" if name == "home" else "home"]
    return json.dumps(body).encode()


def test_stale_scheduled_summary_with_final_evidence_is_recovered(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    key = _req_key(urls.summary("eng.1", listed[3]))
    client = HistoryClient(_eng_2015(**{key: _stub_recovered(listed[3])}))
    client.stored[key] = _stub_recovered(listed[3])
    trino = HistoryTrino()

    run = _run(client, trino, conn)

    assert run.matches == 380 and run.failed == 0
    row = _queue(conn)[("eng.1", 2015, 1)]
    assert (row.state, row.done, row.failed) == (history.DONE, 380, 0)

    edition = Edition(2015, "2015-16", date(2015, 7, 1), date(2016, 6, 30), True, _UNKNOWN)
    competition = Competition(
        700, "eng.1", "English Premier League", Gender.MALE, AgeClass.SENIOR, True, (edition,)
    )
    schedule = schedule_row_from_header(
        _stub_recovered(listed[3]), competition=competition, edition=edition
    )
    assert schedule.status == "STATUS_SCHEDULED"
    assert schedule.terminal and schedule.played_final
    assert (schedule.home_score, schedule.away_score) == (4, 0)
    assert (schedule.home_goals, schedule.away_goals) == ("4", "0")


def test_scheduled_summary_without_enough_evidence_is_not_recovered(conn) -> None:
    listed = _ids(*ENG_2015_PAGES)
    body = json.loads(_stub_recovered(listed[3]))
    for side in body["header"]["competitions"][0]["competitors"]:
        side["winner"] = False  # no winner: contradicts the linescores
    weak = json.dumps(body).encode()
    edition = Edition(2015, "2015-16", date(2015, 7, 1), date(2016, 6, 30), True, _UNKNOWN)
    competition = Competition(
        700, "eng.1", "English Premier League", Gender.MALE, AgeClass.SENIOR, True, (edition,)
    )

    schedule = schedule_row_from_header(weak, competition=competition, edition=edition)

    assert schedule.status == "STATUS_SCHEDULED"
    assert not schedule.terminal and not schedule.played_final
    assert schedule.home_score is None and schedule.away_score is None


def test_parallel_pending_limit_shrinks_without_queued_batch():
    import threading
    from scrapers.espn.parallel import bounded_fetch
    from types import SimpleNamespace
    release = threading.Event()
    started = []
    mutex = threading.Lock()
    cap = [4]
    clients = []
    def factory(slot):
        client = SimpleNamespace(slot=slot, flush=lambda: None)
        clients.append(client)
        return client
    def fetch(client, item):
        with mutex:
            started.append(item)
        if item:
            assert release.wait(3)
        return item
    iterator = bounded_fetch(range(12), fetch, limit=lambda: cap[0], check=lambda: None,
                             client_factory=factory)
    item, _, _ = next(iterator)
    assert item == 0
    cap[0] = 1
    assert len(started) <= 4
    release.set()
    results = [item] + [row[0] for row in iterator]
    assert sorted(results) == list(range(12))
    assert len(clients) == 4


def test_parallel_stop_drains_successful_siblings_and_never_submits_remainder():
    import threading
    from types import SimpleNamespace
    from scrapers.espn.parallel import bounded_fetch
    stopped = threading.Event()
    barrier = threading.Barrier(4)
    started = []
    def check():
        if stopped.is_set():
            raise history._Stop(history.STOPPED)
    def fetch(client, item):
        started.append(item)
        barrier.wait(timeout=3)
        if item == 0:
            stopped.set()
            raise LaneClosed('429 in sibling')
        assert stopped.wait(3)
        return item
    results = []
    with pytest.raises(history._Stop):
        for result in bounded_fetch(range(400), fetch, limit=lambda: 4, check=check,
                                    client_factory=lambda _: SimpleNamespace(flush=lambda: None)):
            results.append(result)
    assert sorted(started) == [0, 1, 2, 3]
    assert sorted(item for item, result, error in results if error is None) == [1, 2, 3]
    assert isinstance(next(error for _, _, error in results if error is not None), LaneClosed)


def test_parallel_one_match_error_retains_every_other_result():
    from types import SimpleNamespace
    from scrapers.espn.parallel import bounded_fetch
    def fetch(client, item):
        if item == 2:
            raise ValueError('broken match')
        return item * 2
    results = list(bounded_fetch(range(10), fetch, limit=lambda: 4, check=lambda: None,
                                client_factory=lambda _: SimpleNamespace(flush=lambda: None)))
    assert len(results) == 10
    assert len([r for r in results if r[2] is None]) == 9
    assert isinstance(next(r[2] for r in results if r[0] == 2), ValueError)


def test_real_history_parallel_workers_write_on_main_thread(conn, tmp_path):
    import threading
    from types import SimpleNamespace
    main_thread = threading.get_ident()
    bodies = _eng_2015()
    client = HistoryClient(bodies)
    client.gate = SimpleNamespace(state_path=tmp_path / 'gate.json', snapshot=lambda: {'step': 2})
    trino = HistoryTrino()
    original_write = trino.insert_dataframe_atomic
    def write(*args, **kwargs):
        assert threading.get_ident() == main_thread
        return original_write(*args, **kwargs)
    trino.insert_dataframe_atomic = write
    workers = []
    def factory(slot, check):
        worker = HistoryClient(bodies)
        worker.hook = lambda _: check()
        worker.close = lambda: None
        workers.append(worker)
        return worker
    run = history.run_history(client=client, trino=trino, conn=conn,
        denominator=load_denominator(), scope=(("eng.1", 2015),), run_id='parallel',
        deadline=NOW + timedelta(minutes=12), now_fn=lambda: NOW, worker_client_factory=factory)
    assert run.matches == 380
    assert len(workers) == 4
    assert len({id(worker.network) for worker in workers}) == 4
    assert not _summaries(client)
    from scrapers.espn.pace_store import PaceStore
    timings = PaceStore(tmp_path / 'pace.sqlite3').rows('write', 0, NOW.timestamp())
    assert [t['matches'] for t in timings] == [160, 160, 60]
    timing = timings[0]
    assert timing['step'] == 2
    assert 0 <= timing['write_seconds'] <= timing['batch_seconds']


def test_history_attempt_publication_never_waits_for_the_publish_lock():
    from types import SimpleNamespace

    calls = []
    client = SimpleNamespace(ledger=(), flush_attempts=lambda conn, **kwargs: calls.append(kwargs) or 0)
    runner = SimpleNamespace(client=client, conn=object(), _journalled=0, _workers=(),
                             _worker_journalled={})
    history._Runner.flush_journal(runner)
    assert calls == [dict(blocking=False)]


def test_flush_journal_batches_client_and_all_workers_into_one_insert(monkeypatch):
    """#2582: client + parallel workers share a single journal INSERT (no 60 s sleep per worker)."""
    from types import SimpleNamespace

    flushed: list[list[str]] = []
    monkeypatch.setattr(history, "journal_rows", lambda entries, **kw: list(entries))
    monkeypatch.setattr(history, "flush_journal", lambda conn, rows: flushed.append(rows))

    client = SimpleNamespace(ledger=["c1", "c2"])
    workers = [SimpleNamespace(ledger=["w1a"]), SimpleNamespace(ledger=["w2a", "w2b"]), SimpleNamespace(ledger=[])]
    runner = SimpleNamespace(
        client=client, conn=object(), run_id="r", task_id="t",
        _journalled=0, _workers=workers, _worker_journalled={},
    )

    history._Runner.flush_journal(runner)
    assert flushed == [["c1", "c2", "w1a", "w2a", "w2b"]]

    # Repeating with no new entries performs no extra INSERT; new worker entries still flush once.
    history._Runner.flush_journal(runner)
    assert len(flushed) == 1
    workers[2].ledger.append("w3a")
    history._Runner.flush_journal(runner)
    assert flushed == [["c1", "c2", "w1a", "w2a", "w2b"], ["w3a"]]


def test_history_write_uses_write_ready_batches_when_configured(monkeypatch):
    """#2582: when child_trino_factory/replace_frame are set, _write uses write_ready_batches."""
    from types import SimpleNamespace

    seen = {}

    def fake_ready(batches, **kwargs):
        seen["batches"] = batches
        seen.update(kwargs)
        return {}

    monkeypatch.setattr(history, "duplicate_owners", lambda *_a: ({}, {}))
    monkeypatch.setattr(history, "write_ready_batches", fake_ready)
    monkeypatch.setattr(history, "write_tournament_batch", lambda *_a, **_kw: pytest.fail("legacy writer used"))
    monkeypatch.setattr(history, "client_state_dir", lambda _c: None)

    factory = object()
    replace_fn = object()
    trino = object()
    payload = SimpleNamespace(schedule=SimpleNamespace(event_id=1))
    runner = SimpleNamespace(
        trino=trino,
        client=SimpleNamespace(flush=lambda: None),
        _workers=(),
        child_trino_factory=factory,
        replace_frame=replace_fn,
        _pace_store=None,
        flush_journal=lambda: None,
        matches=0,
        batches=0,
    )

    history._Runner._write(runner, "uefa.europa", 2016, [payload])
    assert seen["trino"] is trino
    assert seen["child_trino_factory"] is factory
    assert seen["replace_frame"] is replace_fn
    assert len(seen["batches"]) == 1 and seen["batches"][0].matches == [payload]
    assert (runner.matches, runner.batches) == (1, 1)


def test_save_rows_single_merge_avoids_trino_budget_sleep(conn, tmp_path):
    """save_rows executes one MERGE INTO (upsert and drop+upsert) with 0s TrinoBudget sleep."""
    from scrapers.espn.trino_budget import BudgetConnection, statement_keys
    from scrapers.whoscored.trino_budget import TrinoBudget

    recorded: list[str] = []

    class LoggingCursor:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, sql):
            recorded.append(sql)
            return self._inner.execute(sql)

        def fetchall(self):
            return self._inner.fetchall()

        def close(self):
            self._inner.close()

    class LoggingConn:
        def cursor(self):
            return LoggingCursor(conn.cursor())

    now = [1000.0]
    sleeps: list[float] = []
    budget = TrinoBudget(
        tmp_path / "budget",
        clock=lambda: now[0],
        sleep=lambda s: (sleeps.append(s), now.__setitem__(0, now[0] + s)),
    )
    bconn = BudgetConnection(LoggingConn(), budget, "iceberg")

    # Upsert-only: single MERGE, 0s sleep.
    history.save_rows(bconn, [history.QueueRow("eng.1", 2020, 0, history.PENDING, updated_at=NOW, run_id="r1")])
    assert len(recorded) == 1
    assert recorded[0].startswith("MERGE INTO iceberg.ops.espn_history_queue_v1")
    assert statement_keys(recorded[0]) == {
        "commit:iceberg.ops.espn_history_queue_v1",
        "scan:iceberg.ops.espn_history_queue_v1",
    }
    assert sleeps == []

    # Advance past 60s window; expand (drop season row + insert type rows) is also 1 MERGE, 0s sleep.
    now[0] += 61.0
    recorded.clear()
    history.save_rows(
        bconn,
        [history.QueueRow("eng.1", 2020, 1, history.PENDING, updated_at=NOW, run_id="r1")],
        drop=[("eng.1", 2020, 0)],
    )
    assert len(recorded) == 1
    assert recorded[0].startswith("MERGE INTO iceberg.ops.espn_history_queue_v1")
    assert sleeps == []
    q = history.load_queue(conn)
    assert ("eng.1", 2020, 0) not in q and ("eng.1", 2020, 1) in q


def test_history_caches_duplicate_owners_and_startup_debt_across_batches(conn):
    """Combined single-scan loads stored+duplicates+debt once per type; no per-batch duplicate scans."""
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    dup_queries = []
    combined_queries = []
    orig_exec = trino.execute_query

    def tracked(sql, params=None):
        if "duplicate_of IS NULL AND event_id IN" in sql:
            dup_queries.append(sql)
        if sql.startswith("WITH scanned AS (") and "LEFT JOIN relevant ON true" in sql:
            combined_queries.append(sql)
        return orig_exec(sql, params)

    trino.execute_query = tracked
    run = _run(client, trino, conn)

    assert run.reason == history.IDLE and run.matches == 380 and run.batches == 3
    # Zero separate duplicate_owners scans; one combined scan for the whole 3-batch type.
    assert dup_queries == []
    assert len(combined_queries) == 1
    # live_debt: 1 inventory/expand check + 1 combined scan + 2 inter-batch checks.
    debt_queries = [q for q in trino.queries if "AS debt" in q]
    assert len(debt_queries) == 4


def test_type_match_state_sql_executes_in_duckdb_and_classifies_single_scan():
    """Combined _build_type_match_state_query executes in DuckDB and uses 1 scan of espn_match."""
    import duckdb
    from scrapers.espn.bronze_schema import BRONZE_DATABASE, MATCH_TABLE, TABLES
    from scrapers.espn.trino_budget import statement_keys
    from scrapers.espn.trino_manager import EspnTrinoTableManager

    mgr = object.__new__(EspnTrinoTableManager)
    sql, params = history._build_type_match_state_query(
        ["eng.1"], NOW, "esp.1", 2020, [10, 20, 30]
    )
    assert statement_keys(sql) == {"scan:iceberg.bronze.espn_match"}

    db = duckdb.connect(":memory:")
    try:
        db.execute("ATTACH ':memory:' AS iceberg")
        db.execute(f"CREATE SCHEMA iceberg.{BRONZE_DATABASE}")
        schema = TABLES[MATCH_TABLE]
        types = mgr.arrow_schema_to_trino(schema)
        cols = ", ".join(f'"{name}" {types[name]}' for name in schema.names)
        db.execute(f"CREATE TABLE iceberg.{BRONZE_DATABASE}.{MATCH_TABLE} ({cols})")
        ts = datetime(2026, 9, 27, 12, 0)
        # 1) Stored match of target edition (esp.1, 2020, 10)
        # 2) Cross-edition owner in another competition (uefa.champions, 2020, 20)
        # 3) Cross-edition _qual row to retake (esp.1_qual, 2020, 30)
        for slug, yr, eid, kickoff, dup, pub in (
            ("esp.1", 2020, 10, ts, None, ts),
            ("uefa.champions", 2020, 20, ts, None, ts),
            ("esp.1_qual", 2020, 30, ts, None, ts),
        ):
            db.execute(
                f"INSERT INTO iceberg.{BRONZE_DATABASE}.{MATCH_TABLE} "
                "(competition_slug, season_year, event_id, kickoff, kickoff_confirmed, status, "
                "status_map_version, terminal, played_final, terminal_nonplayed, home_team_id, "
                "home_team, away_team_id, away_team, duplicate_of, parse_state, parser_version, "
                "lineup_state, raw_uri, raw_sha256, _source_fetched_at, first_published_at, status_checked_at) "
                "VALUES (?, ?, ?, ?, true, 'STATUS_FULL_TIME', 'v4', true, true, false, 1, 'A', 2, 'B', ?, "
                "'captured', 'v7', 'captured', 's3://x', 'aa', ?, ?, ?)",
                [slug, yr, eid, kickoff, dup, ts, pub, ts],
            )
        trino = type("DuckTrino", (), {"execute_query": lambda self, q, p=None: db.execute(q, list(p or ())).fetchall()})()
        debt, stored, owners, retake = history._load_type_match_state(
            trino, ["eng.1"], NOW, "esp.1", 2020, [10, 20, 30]
        )
        assert debt == 0
        assert set(stored) == {10}
        assert owners == {20: "uefa.champions:2020"}
        assert retake == {("esp.1_qual", 2020): [30]}
    finally:
        db.close()


def test_resumed_closed_season_does_single_espn_match_scan_before_batch_1(conn, monkeypatch):
    """On a resumed tick with cached closed-season metadata, only 1 espn_match scan runs before batch 1."""
    monkeypatch.setattr(history, "BATCH_MATCHES", 40)
    client, trino = HistoryClient(_eng_2015()), HistoryTrino()
    # Warm raw cache + queue by running 1 batch (stopped after 40 summaries).
    def stop_after_one(key: str) -> None:
        if len(_summaries(client)) >= 40:
            raise LaneClosed("pause after batch 1")

    client.hook = stop_after_one
    first = _run(client, trino, conn)
    assert first.matches == 40 and first.batches == 1

    # Second run resumes the LISTED closed season: raw cache hits season+type_events (0 HTTP),
    # so only ONE combined espn_match scan runs before fetching batch 2 (zero pre-scan live_debt!).
    trino.queries.clear()
    client.hook = lambda key: (_ for _ in ()).throw(LaneClosed("pause after batch 2")) if len(_summaries(client)) >= 80 else None
    pre_fetch_scans = []
    orig_exec = trino.execute_query
    fetch_started = [False]

    def spy_exec(sql, params=None):
        if not fetch_started[0] and "espn_match" in sql:
            pre_fetch_scans.append(sql)
        return orig_exec(sql, params)

    orig_fetch = client.fetch_json
    def spy_fetch(url, *args, **kwargs):
        if "/summary" in url:
            fetch_started[0] = True
        return orig_fetch(url, *args, **kwargs)

    trino.execute_query = spy_exec
    client.fetch_json = spy_fetch
    second = _run(client, trino, conn)
    assert second.matches == 40
    assert len(pre_fetch_scans) == 1
    assert pre_fetch_scans[0].startswith("WITH scanned AS (")
