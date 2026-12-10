"""Offline deep contracts, failures and Summary compatibility (#1513)."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pytest

from scrapers.espn import deep, deep_parser as parser
from scrapers.espn.bronze_writer import write_tournament_batch
from scrapers.espn.deep_schema import PLAYS_SCHEMA, PLAYS_TABLE
from scrapers.espn.gate import TransportGate
from scrapers.espn.transport_contracts import LaneClosed
from tests.unit.scrapers.test_espn_bronze_writer import FakeTrino, _batch, _match

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def isolated_state(tmp_path, monkeypatch):
    monkeypatch.setenv("ESPN_GATE_STATE_PATH", str(tmp_path / "gate.json"))


def stats(value=None):
    values = [{"name": "totalPasses", "value": 400}]
    if value is not None:
        values.append({"name": "expectedGoals", "value": value})
    return {"splits": {"categories": [{"name": "general", "stats": values}]}}


PROBES = Path(__file__).resolve().parents[2] / "fixtures" / "espn" / "probes"


def probe(name):
    return json.loads((PROBES / name).read_text())


def player_body(athlete, name="core_player_statistics_eng1_401879300_384_241187.json"):
    body = probe(name)
    body["athlete"] = {"$ref": f"http://sports.core.api.espn.com/v2/sports/soccer/leagues/eng.1/"
                               f"seasons/2026/athletes/{athlete}?lang=en&region=us"}
    return body


def roster_body(lineup):
    entries = probe("core_roster_eng1_401879300_384.json")["entries"]
    return {"entries": [{**entries[0], "playerId": row["athlete_id"], "starter": row["starter"],
                         "subbedIn": {"didSub": row["subbed_in"]},
                         "subbedOut": {"didSub": row["subbed_out"]}} for row in lineup]}


def page(index=1, count=1000, size=500):
    return {"count": count, "pageIndex": index, "pageCount": (count + size - 1) // size,
            "items": [{"id": str(i + 1), "expectedGoals": 0.0} for i in
                      range((index - 1) * size, min(index * size, count))]}


@pytest.mark.parametrize("count,level", [(0, "light"), (49, "light"), (50, None), (99, None),
    (100, "medium"), (400, "medium"), (401, None), (999, None), (1000, "full")])
def test_depth_thresholds(count, level):
    assert parser.deep_level(count) == level


@pytest.mark.parametrize("count,support,value,expected", [
    (14, None, 0.0, None), (1450, False, 0.0, None),
    (1450, True, 0.0, 0.0), (1450, True, 1.7, 1.7),
])
def test_xg_placeholder_and_real_zero(count, support, value, expected):
    # Actual source JSON is kept, with unsupported placeholders replaced by NULL.
    body = parser.statistics(stats(value))
    masked = parser.mask_xg(body, support if parser.deep_level(count) == "full" else None)
    assert masked["splits"]["categories"][0]["stats"][1]["value"] == expected
    assert parser.play_values({"id": "1", "expectedGoals": value}, support)["xg"] == expected


@pytest.mark.parametrize("support,value,expected", [
    (None, 0.0, None), (False, 0.0, None), (True, 0.0, 0.0), (True, 0.4, 0.4)])
def test_derived_xg_statistics_are_masked(support, value, expected):
    body = {"splits": {"categories": [{"name": "goalKeeping", "stats": [
        {"name": "expectedGoalsConceded", "value": value, "displayValue": str(value)}]}]},
        "expectedAssistsSetPlay": value}
    masked = parser.mask_xg(parser.statistics(body), support)
    stat = masked["splits"]["categories"][0]["stats"][0]
    assert (stat["value"], masked["expectedAssistsSetPlay"]) == (expected, expected)
    assert stat["displayValue"] == (None if expected is None else str(value))
    assert parser.xg_support([body]) is (True if value else None)


def test_xg_requires_content_evidence():
    assert parser.xg_support([stats(0.0)]) is None
    assert parser.xg_support([stats()]) is False
    assert parser.xg_support([stats(0), stats(0.2)]) is True
    assert parser.xg_support([{"shotMapAvailable": True, "count": 1500}]) is False


def test_two_pages_and_duplicate_guard():
    assert len(parser.collect_plays(lambda index: page(index))) == 1000
    with pytest.raises(parser.EspnParseError, match="duplicate"):
        parser.collect_plays(lambda index: {**page(index), "items": page(1)["items"]})
    with pytest.raises(parser.EspnParseError):
        parser.collect_plays(lambda index: {**page(index), "pageIndex": 2})


def fixture_bronze():
    trino = FakeTrino()
    trino.tables[PLAYS_TABLE] = []
    payload = _match(1, "aa")
    write_tournament_batch(_batch(payload), trino=trino)
    return trino, payload


def publish(trino, payload, support=True):
    raw = payload.raw
    teams = {row.team_id: (stats(0 if row.home_away == "home" else 0.2), raw)
             for row in payload.summary.matchsheet}
    plays = [({"id": str(index + 1), "expectedGoals": 0.0}, raw) for index in range(1000)]
    return deep.publish_deep(trino=trino, slug="eng.1", year=2020, event_id=1,
                             plays=plays, teams=teams, manifest=[{"raw_uri": raw.raw_uri}], has_xg=support)


def test_deep_repeat_and_summary_preserve_data():
    trino, payload = fixture_bronze()
    first_published = trino.tables["espn_match"][0]["first_published_at"]
    assert publish(trino, payload)
    assert not publish(trino, payload)
    assert len(trino.tables[PLAYS_TABLE]) == 1000
    before = deepcopy(trino.tables[PLAYS_TABLE])
    write_tournament_batch(_batch(payload), trino=trino)
    assert trino.tables[PLAYS_TABLE] == before
    match = trino.tables["espn_match"][0]
    assert match["deep_state"] == "completed"
    assert match["first_published_at"] == first_published
    assert all(json.loads(row["deep_stats_json"])["parser_version"] == parser.PARSER_VERSION
               for row in trino.tables["espn_team_stats"])
    assert len({row["_batch_id"] for row in before}) == 1


def test_interrupted_publication_never_marks_completed():
    trino, payload = fixture_bronze()
    original = trino.insert_dataframe_atomic

    def fail(schema, table, frame, **kwargs):
        if table == "espn_match":
            raise RuntimeError("interrupted marker")
        return original(schema, table, frame, **kwargs)

    trino.insert_dataframe_atomic = fail
    with pytest.raises(RuntimeError, match="interrupted"):
        publish(trino, payload)
    assert trino.tables["espn_match"][0]["deep_state"] == "pending"
    trino.insert_dataframe_atomic = original
    write_tournament_batch(_batch(payload), trino=trino)
    assert all(row["deep_stats_json"] is not None for row in trino.tables["espn_team_stats"])
    assert publish(trino, payload)
    assert len(trino.tables[PLAYS_TABLE]) == 1000


def test_play_schema_and_provenance():
    import pyarrow as pa
    trino, payload = fixture_bronze()
    publish(trino, payload)
    pa.Table.from_pylist(trino.tables[PLAYS_TABLE], schema=PLAYS_SCHEMA)
    assert trino.tables[PLAYS_TABLE][0]["raw_sha256"] == payload.raw.raw_sha256
    assert trino.calls[-3]["table"] == PLAYS_TABLE
    assert trino.calls[-1]["table"] == "espn_match"


def test_deep_quota_shared_by_concurrent_clients(tmp_path):
    now = datetime(2026, 10, 30, tzinfo=timezone.utc)
    # Request directly under the gate lock at explicit instants: no network/waits.
    gates = [TransportGate(state_path=tmp_path / "gate.json", lane="history", purpose="deep",
                           utcnow_fn=lambda: now, admission_check=lambda: None) for _ in range(2)]
    def acquire(gate):
        with gate._state() as state:
            return gate._try_acquire(state, "core", now.timestamp())
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, gates))
    from scrapers.espn.gate import Permit
    assert sum(isinstance(result, Permit) for result in results) == 1
    snap = gates[0].snapshot()
    assert snap["daily"]["history"]["requests"] == 1
    # Remove only global spacing: the independent deep share must still block.
    with gates[0]._state() as state:
        for index in range(1, 6):
            state["next_permit_at"] = 0
            assert isinstance(gates[0]._try_acquire(state, "core", now.timestamp() + index), Permit)
        state["next_permit_at"] = 0
        result = gates[0]._try_acquire(state, "core", now.timestamp() + 10)
    assert isinstance(result, float)


def test_deep_requires_debt_check(tmp_path):
    gate = TransportGate(state_path=tmp_path / "gate.json", lane="history", purpose="deep")
    with pytest.raises(LaneClosed, match="no live-debt"):
        gate.acquire("core")


@pytest.fixture
def runner(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from scrapers.espn.deep_store import ensure_depth_table
    duckdb = pytest.importorskip("duckdb")
    conn = duckdb.connect(":memory:")
    conn.execute("ATTACH ':memory:' AS iceberg")
    ensure_depth_table(conn)
    base, payload = fixture_bronze()

    class Bronze(FakeTrino):
        strict_editions = False

        def execute_query(self, sql, params=None):
            if "AS debt" in sql:
                return self.debt
            if "AS is_debt" in sql:
                if self.debt != [(0,)]:
                    if not self.debt:
                        return []
                    val = self.debt[0][0]
                    return [(None if val is None else int(val), None, None, None, None, None, None, None)]
                full_set = set()
                pairs = []
                if params:
                    # Params contain full_editions followed by needed_editions (each as slug, year).
                    all_pairs = [(params[i], int(params[i + 1])) for i in range(0, len(params), 2)]
                    if "WHEN false THEN 1" in sql:
                        full_count = 0
                    else:
                        full_part = sql.split("ELSE row_number()", 1)[0]
                        full_count = full_part.count("(?, ?)")
                    full_set = set(all_pairs[:full_count])
                    pairs = all_pairs[full_count:]
                rows = []
                for slug, year in pairs:
                    matched = [
                        r for r in self.tables["espn_match"]
                        if r["competition_slug"] == slug and r["season_year"] == year
                        and r["played_final"] and r["first_published_at"] is not None
                        and r["duplicate_of"] is None
                    ]
                    if not matched and not self.strict_editions:
                        matched = [
                            r for r in self.tables["espn_match"]
                            if r["played_final"] and r["first_published_at"] is not None
                            and r["duplicate_of"] is None
                        ]
                    matched = sorted(matched, key=lambda item: item["event_id"])
                    if (slug, year) not in full_set:
                        matched = matched[:1]
                    for r in matched:
                        rows.append((
                            0, slug, year, r["event_id"],
                            r["home_team_id"], r["away_team_id"], r["deep_state"], r["lineup_state"],
                        ))
                return rows if rows else [(0, None, None, None, None, None, None, None)]
            if "AS xg_true_rows" in sql:
                editions = {(params[i], int(params[i + 1])) for i in range(0, len(params or ()), 2)}
                grouped = {}
                for row in self.tables["espn_team_stats"]:
                    key = (row["competition_slug"], row["season_year"])
                    if key not in editions:
                        continue
                    rec = grouped.setdefault((key[0], key[1], row["event_id"]), [0, 0, 0, 0])
                    rec[0] += 1
                    value = row["deep_stats_json"]
                    if isinstance(value, str):
                        parsed = json.loads(value)
                        if parsed.get("has_xg") is True:
                            rec[1] += 1
                        if parsed.get("players_state") == "pending":
                            rec[2] += 1
                        elif parsed.get("players_state") == "not_applicable":
                            rec[3] += 1
                return [(s, y, eid, *counts) for (s, y, eid), counts in sorted(grouped.items())]
            if "espn_depth_v1" in sql or "_retry_v1" in sql:
                return conn.execute(sql, params).fetchall()
            if sql == deep.PLAYERS_PENDING_SQL:
                pending = {}
                lineup = {row["event_id"]: row["lineup_state"] for row in self.tables["espn_match"]
                          if (row["competition_slug"], row["season_year"]) == params}
                for row in self.tables["espn_team_stats"]:
                    value = row["deep_stats_json"]
                    state = json.loads(value).get("players_state") if isinstance(value, str) else None
                    if row["event_id"] in lineup and (state == "pending" or state == "not_applicable"
                                                      and lineup[row["event_id"]] == "captured"):
                        pending[row["event_id"]] = pending.get(row["event_id"], 0) + 1
                return [(event_id,) for event_id, count in sorted(pending.items()) if count == 2]
            if sql.startswith("SELECT event_id, home_team_id"):
                return [(row["event_id"], row["home_team_id"], row["away_team_id"], row["deep_state"])
                        for row in self.tables["espn_match"]]
            return super().execute_query(sql, params)

    bronze = Bronze()
    bronze.tables = base.tables
    bronze.debt = [(0,)]
    now = datetime(2026, 10, 30, tzinfo=timezone.utc)

    class Client:
        before_attempt = None
        sleep_fn = None
        ledger = ()
        failed_page = False
        flushes = 0
        calls = []
        gate = TransportGate(state_path=tmp_path / "gate.json", lane="history", purpose="deep",
                             utcnow_fn=lambda: now)

        raw = {}

        def fetch_json(self, url, endpoint, params, force_refresh=True, **kwargs):
            # Raw-store replay: no gate attempt and no request, like the transport.
            key = (url, tuple(sorted(params.items())))
            if not force_refresh and key in self.raw:
                return self.raw[key]
            self.before_attempt()
            self.calls.append((url, params))
            if url.endswith("/roster"):
                event, team = (int(url.split(f"/{part}/")[1].split("/")[0])
                               for part in ("events", "competitors"))
                data = roster_body([row for row in bronze.tables["espn_match_lineup"]
                                    if (row["event_id"], row["team_id"]) == (event, team)])
            elif "/roster/" in url:
                data = player_body(int(url.split("/roster/")[1].split("/")[0]))
            elif "plays" in url:
                if params["limit"] == "1":
                    data = page(1, size=1)
                elif self.failed_page and params.get("page") == "2":
                    raise parser.EspnParseError("page interrupted")
                else:
                    data = page(int(params.get("page", "1")))
            else:
                data = stats(0.2)
            self.raw[key] = SimpleNamespace(json_data=data, raw_uri=payload.raw.raw_uri,
                                            content_hash=payload.raw.raw_sha256,
                                            fetched_at=now.isoformat())
            return self.raw[key]

        def flush(self):
            self.flushes += 1

    client = Client()
    monkeypatch.setattr(deep, "flush_journal", lambda *a, **k: None)
    denominator = SimpleNamespace(targets=lambda: {"eng.1"}, live_targets=lambda: {"eng.1"},
                                  row=lambda slug: SimpleNamespace(current_season_year=2020))
    arguments = dict(client=client, trino=bronze, conn=conn, denominator=denominator,
                     run_id="offline", deadline=now + timedelta(minutes=12), stop_file=tmp_path / "history.off",
                     now_fn=lambda: now)
    yield SimpleNamespace(args=arguments, client=client, bronze=bronze, conn=conn)
    conn.close()


def test_runner_maps_publishes_and_resumes_without_requests(runner):
    report = deep.run_deep(**runner.args)
    assert report["completed"] == 1
    assert report["mapped"] == 1
    assert report["failed"] == 0
    assert runner.client.flushes > 0
    assert len(runner.bronze.tables[PLAYS_TABLE]) == 1000
    before = len(runner.client.calls)
    assert deep.run_deep(**runner.args)["completed"] == 0
    assert len(runner.client.calls) == before
    rows = runner.conn.execute("SELECT competition_slug, source_season_year, deep_level, has_xg "
                               "FROM iceberg.ops.espn_depth_v1").fetchall()
    assert rows == [("eng.1", 2020, "full", True)]


def test_runner_incomplete_page_does_not_publish(runner):
    runner.client.failed_page = True
    report = deep.run_deep(**runner.args)
    assert report["failed"] == 1
    assert report["completed"] == 0
    assert not runner.bronze.tables[PLAYS_TABLE]
    assert runner.bronze.tables["espn_match"][0]["deep_state"] == "pending"
    runner.client.failed_page = False
    assert deep.run_deep(**runner.args)["completed"] == 0
    later = runner.args["now_fn"]() + timedelta(days=1)
    runner.args.update(now_fn=lambda: later, deadline=later + timedelta(minutes=12))
    assert deep.run_deep(**runner.args)["completed"] == 1


@pytest.mark.parametrize("debt", [[(1,)], [(None,)], []])
def test_runner_debt_or_unknown_never_requests(runner, debt):
    runner.bronze.debt = debt
    assert "live debt" in deep.run_deep(**runner.args)["reason"]
    assert not runner.client.calls


def test_runner_checks_stop_again_before_network(runner):
    # The callback installed in the gate is re-evaluated after each pace wait.
    original = runner.client.fetch_json

    def stopped(*args, **kwargs):
        runner.args["stop_file"].touch()
        return original(*args, **kwargs)

    runner.client.fetch_json = stopped
    assert deep.run_deep(**runner.args)["reason"] == "stop file"
    assert not runner.client.calls


def test_depth_registry_seasons_do_not_overwrite(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    save_depth(runner.conn, Depth("eng.1", 2015, 200, "medium"))
    save_depth(runner.conn, Depth("eng.1", 2026, 1450, "full", False))
    save_depth(runner.conn, Depth("eng.1", 2026, 1600, "full", True))
    assert runner.conn.execute("SELECT source_season_year, plays_count, has_xg FROM iceberg.ops.espn_depth_v1 "
                               "ORDER BY source_season_year").fetchall() == [(2015, 200, None), (2026, 1600, True)]


def test_summary_and_deep_publications_serialize():
    trino, payload = fixture_bronze()
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(write_tournament_batch, _batch(payload), trino=trino),
                   pool.submit(publish, trino, payload)]
        for future in futures:
            future.result()
    assert trino.tables["espn_match"][0]["deep_state"] == "completed"
    assert len(trino.tables[PLAYS_TABLE]) == 1000
    assert all(row["deep_stats_json"] is not None for row in trino.tables["espn_team_stats"])


def test_confirmed_xg_upgrades_previous_nulls():
    trino, payload = fixture_bronze()
    assert publish(trino, payload, support=None)
    assert trino.tables[PLAYS_TABLE][0]["xg"] is None
    assert publish(trino, payload, support=True)
    assert trino.tables[PLAYS_TABLE][0]["xg"] == 0.0
    assert all(json.loads(row["deep_stats_json"])["has_xg"] is True
               for row in trino.tables["espn_team_stats"])


def test_bad_first_match_does_not_block_remaining_matches(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=runner.args["now_fn"]()))
    write_tournament_batch(_batch(_match(2, "bb")), trino=runner.bronze)
    original = runner.client.fetch_json

    def broken(url, endpoint, params, **kwargs):
        if "/events/1/" in url and params.get("page") == "2":
            raise parser.EspnParseError("first match page interrupted")
        return original(url, endpoint, params, **kwargs)

    runner.client.fetch_json = broken
    report = deep.run_deep(**runner.args)
    assert report["failed"] == 1 and report["completed"] == 1
    assert {row["event_id"]: row["deep_state"] for row in runner.bronze.tables["espn_match"]} == {
        1: "pending", 2: "completed"}


def test_runner_upgrades_completed_match_after_later_xg_confirmation(runner):
    write_tournament_batch(_batch(_match(2, "bb")), trino=runner.bronze)
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        if "/events/1/" in url and url.endswith("statistics"):
            result.json_data = stats(0.0)
        elif "/events/1/" in url and "/roster/" in url:
            body = deepcopy(result.json_data)
            for cat in body["splits"]["categories"]:
                for stat in cat["stats"]:
                    if stat["name"].startswith("expected"):
                        stat["value"] = 0.0
            result.json_data = body
        return result

    runner.client.fetch_json = content
    # Mapping run probes eng.1 (rn=1) and completes event 1 with unconfirmed xG.
    assert deep.run_deep(**runner.args)["completed"] == 1
    # Next run sees eng.1 as classified full, completes event 2, and proves season xG support.
    assert deep.run_deep(**runner.args)["completed"] == 1
    evidence = json.loads(runner.conn.execute("SELECT manifest_json FROM iceberg.ops.espn_depth_v1").fetchone()[0])
    assert any(entry.get("probe") is True and entry["event_id"] == 1 for entry in evidence)
    assert any("team_id" in entry and entry["event_id"] == 2 for entry in evidence)
    # On resumption the first match is upgraded to real 0.0 xG.
    assert deep.run_deep(**runner.args)["completed"] == 1
    assert all(row["xg"] == 0.0 for row in runner.bronze.tables[PLAYS_TABLE])


def test_real_transport_stop_during_gate_wait(tmp_path):
    from scrapers.espn.transport import EspnHttpClient
    from scrapers.espn.raw_store import EspnRawStore
    from scrapers.espn import urls
    from tests.unit.scrapers.test_espn_transport import FakeSession

    now = datetime(2026, 10, 30, tzinfo=timezone.utc)
    stopped = False

    def check():
        if stopped:
            raise LaneClosed("stop after wait")

    def sleep(seconds):
        nonlocal stopped
        stopped = True

    gate = TransportGate(state_path=tmp_path / "gate.json", lane="history", purpose="deep",
                         admission_check=check, sleep_fn=sleep, utcnow_fn=lambda: now)
    with gate._state() as state:
        state["next_permit_at"] = now.timestamp() + 10
    client = EspnHttpClient(raw_store=EspnRawStore.from_uri(f"file://{tmp_path}/raw"),
                            gate=gate, session=FakeSession([]), environ={})
    request = urls.plays("eng.1", 1)
    try:
        with pytest.raises(LaneClosed, match="stop after wait"):
            client.fetch_json(request.url, request.endpoint, request.params)
        assert not client.session.calls
    finally:
        client.close()


def test_cost_uses_attempts_even_without_request_ledger(runner, tmp_path):
    from scrapers.espn.attempts import AttemptJournal
    from scrapers.espn.transport_contracts import EndpointType
    journal = AttemptJournal(tmp_path / "attempts.sqlite3")
    runner.client.attempt_journal = journal
    def interrupted(*args, **kwargs):
        attempt = journal.begin(run_id="offline", task_id="run_deep", requested_at=runner.args["now_fn"](),
                                origin="https://sports.core.api.espn.com", endpoint=EndpointType.PLAYS,
                                lane="history", step=0)
        journal.finish(attempt, status=503, timeout=False, http_ms=1, direct_bytes=123)
        raise LaneClosed("stopped before retry ledger")

    runner.client.fetch_json = interrupted
    report = deep.run_deep(**runner.args)
    assert report["requests"] == 1 and report["direct_bytes"] == 123
    assert report["request_ledger_complete"] is False
    assert report["retries"] is None


@pytest.mark.parametrize("level,expected", [("light", None), ("full_without_xg", None), ("full_with_xg", 0.0)])
def test_runner_xg_source_contract(runner, level, expected):
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        if level == "light" and "plays" in url:
            result.json_data = page(1, count=14, size=1)
        if level == "full_without_xg" and url.endswith("statistics"):
            result.json_data = stats(0.0)
        return result

    runner.client.fetch_json = content
    report = deep.run_deep(**runner.args)
    assert report["failed"] == 0
    if level == "light":
        assert report["completed"] == 0
        assert all(row["deep_stats_json"] is None for row in runner.bronze.tables["espn_team_stats"])
        assert not any(url.endswith("statistics") for url, _ in runner.client.calls)
    else:
        assert report["completed"] == 1
        assert runner.bronze.tables[PLAYS_TABLE][0]["xg"] == expected
        values = [json.loads(row["deep_stats_json"])["statistics"]["splits"]["categories"][0]["stats"][1]["value"]
                  for row in runner.bronze.tables["espn_team_stats"]]
        assert values == ([None, None] if expected is None else [0.2, 0.2])


def test_map_pass_precedes_expensive_full_collection(runner):
    from types import SimpleNamespace
    runner.args["denominator"] = SimpleNamespace(
        targets=lambda: {"eng.1", "esp.1"}, live_targets=lambda: {"eng.1", "esp.1"},
        row=lambda slug: SimpleNamespace(current_season_year=2020))
    report = deep.run_deep(**runner.args)
    # Fixture stores the same candidate for both slugs; the important ordering
    # is the two cheap registry probes before either full-page download.
    calls = runner.client.calls
    assert calls[0][1]["limit"] == calls[1][1]["limit"] == "1"
    assert "/leagues/eng.1/" in calls[0][0]
    assert "/leagues/esp.1/" in calls[1][0]


def test_new_depth_targets_precede_failed_probe_retries(runner):
    from types import SimpleNamespace
    from scrapers.espn.deep_store import Depth, save_depth
    save_depth(runner.conn, Depth("eng.1", 2020, checked_at=runner.args["now_fn"](), error="previous error"))
    runner.args["denominator"] = SimpleNamespace(
        targets=lambda: {"eng.1", "esp.1"}, live_targets=lambda: {"eng.1", "esp.1"},
        row=lambda slug: SimpleNamespace(current_season_year=2020))
    deep.run_deep(**runner.args)
    assert "/leagues/esp.1/" in runner.client.calls[0][0]


@pytest.mark.parametrize("remaining", [0, 1])
def test_deep_creates_missing_summary_teams(remaining):
    trino, payload = fixture_bronze()
    trino.tables["espn_team_stats"] = trino.tables["espn_team_stats"][:remaining]
    assert publish(trino, payload)
    rows = trino.tables["espn_team_stats"]
    assert len(rows) == 2
    match = trino.tables["espn_match"][0]
    assert {row["team_id"] for row in rows} == {match["home_team_id"], match["away_team_id"]}
    assert all(row["deep_stats_json"] is not None for row in rows)
    assert all(row["raw_sha256"] == payload.raw.raw_sha256 for row in rows)
    write_tournament_batch(_batch(payload), trino=trino)
    assert all(row["deep_stats_json"] is not None for row in trino.tables["espn_team_stats"])


def test_writer_lock_uses_explicit_state_only(tmp_path, monkeypatch):
    from scrapers.espn import deep_store, gate

    def forbidden():
        raise AssertionError("implicit production state")

    monkeypatch.setattr(gate, "default_state_path", forbidden)
    monkeypatch.setattr(deep_store, "default_state_path", forbidden, raising=False)
    trino = FakeTrino()
    write_tournament_batch(_batch(_match(1, "aa")), trino=trino)
    write_tournament_batch(_batch(_match(1, "aa")), trino=trino, state_dir=tmp_path)
    assert len(list((tmp_path / "edition-locks").glob("*.lock"))) == 1


def test_probe_budget_preserves_full_collection_and_defers_errors(runner):
    from types import SimpleNamespace
    from scrapers.espn.deep_store import Depth, save_depth
    now = runner.args["now_fn"]()
    clock = [now]
    runner.args.update(now_fn=lambda: clock[0], deadline=now + timedelta(minutes=2))
    slugs = {"eng.1", *(f"bad{i}" for i in range(13))}
    runner.args["denominator"] = SimpleNamespace(
        targets=lambda: slugs, live_targets=lambda: slugs,
        row=lambda slug: SimpleNamespace(current_season_year=2020))
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        if "/leagues/bad" in url:
            clock[0] += timedelta(seconds=10)
            runner.client.before_attempt()
            runner.client.calls.append((url, params))
            raise parser.EspnParseError("invalid depth probe")
        return original(url, endpoint, params, **kwargs)

    runner.client.fetch_json = content
    report = deep.run_deep(**runner.args)
    assert report["completed"] == 1
    assert clock[0] < runner.args["deadline"]
    failed_slugs = {row[0] for row in runner.conn.execute(
        "SELECT competition_slug FROM iceberg.ops.espn_depth_v1 WHERE error IS NOT NULL").fetchall()}
    assert failed_slugs
    runner.client.calls.clear()
    deep.run_deep(**runner.args)
    assert not any(f"/leagues/{slug}/" in url for slug in failed_slugs for url, _ in runner.client.calls)


def test_probe_budget_expiring_during_debt_query_still_collects_full(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    now = runner.args["now_fn"]()
    clock = [now]
    runner.args.update(now_fn=lambda: clock[0], deadline=now + timedelta(minutes=2))
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    original = runner.bronze.execute_query

    def query(sql, params=None):
        if "AS is_debt" in sql or "AS debt" in sql:
            clock[0] += timedelta(seconds=25)
        return original(sql, params)

    runner.bronze.execute_query = query
    assert deep.run_deep(**runner.args)["completed"] == 1


def test_probe_budget_expires_inside_real_gate_and_full_still_runs(runner, tmp_path, monkeypatch):
    from types import SimpleNamespace
    from scrapers.espn.deep_store import Depth, save_depth
    from scrapers.espn.raw_store import EspnRawStore
    from scrapers.espn.transport import EspnHttpClient
    from tests.unit.scrapers.test_espn_transport import FakeSession

    now = runner.args["now_fn"]()
    clock = [now]
    runner.args.update(now_fn=lambda: clock[0], deadline=now + timedelta(minutes=2))
    runner.args["denominator"] = SimpleNamespace(
        targets=lambda: {"bad", "eng.1"}, live_targets=lambda: {"bad", "eng.1"},
        row=lambda slug: SimpleNamespace(current_season_year=2020))
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    gate = runner.client.gate
    gate.utcnow_fn = lambda: clock[0]
    with gate._state() as state:
        state["next_permit_at"] = now.timestamp() + 60

    def sleep(seconds, check):
        clock[0] += timedelta(seconds=25)
        check()

    monkeypatch.setattr(deep, "interruptible_sleep", sleep)
    real = EspnHttpClient(raw_store=EspnRawStore.from_uri((tmp_path / "raw").as_uri()),
                         gate=gate, session=FakeSession([]), environ={})
    original = runner.client.fetch_json

    def fetch(url, endpoint, params, **kwargs):
        if "/leagues/bad/" in url:
            return real.fetch_json(url, endpoint, params, **kwargs)
        return original(url, endpoint, params, **kwargs)

    runner.client.fetch_json = fetch
    try:
        assert deep.run_deep(**runner.args)["completed"] == 1
        assert real.ledger[-1].disposition == "lane_closed"
        assert not real.session.calls
    finally:
        real.close()


def test_failed_prefix_defers_and_queue_advances_across_bounded_runs(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    now = runner.args["now_fn"]()
    clock = [now]
    runner.args.update(now_fn=lambda: clock[0])
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    for event_id in range(2, 6):
        write_tournament_batch(_batch(_match(event_id, str(event_id))), trino=runner.bronze)
    original = runner.client.fetch_json
    attempted = []

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        clock[0] += timedelta(seconds=1)
        if url.endswith("statistics") and "/events/5/" not in url:
            clock[0] += timedelta(seconds=30)
            attempted.append(int(url.split("/events/")[1].split("/")[0]))
            raise parser.EspnParseError("bad team statistics")
        return result

    runner.client.fetch_json = content
    reports = []
    for _ in range(5):
        runner.args["deadline"] = clock[0] + timedelta(seconds=31)
        reports.append(deep.run_deep(**runner.args))
    assert sum(report["completed"] for report in reports) == 1
    assert attempted == [1, 2, 3, 4]
    assert runner.conn.execute("SELECT event_id FROM iceberg.ops.espn_deep_retry_v1 "
                               "ORDER BY event_id").fetchall() == [(1,), (2,), (3,), (4,)]
    # Once due, a repaired match is retried and its persistent deferral removed.
    clock[0] = now + timedelta(days=1, minutes=5)
    runner.args["deadline"] = clock[0] + timedelta(minutes=12)
    runner.client.fetch_json = original
    assert deep.run_deep(**runner.args)["completed"] == 4
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_retry_v1").fetchall() == []


def test_interrupted_match_is_deferred_on_next_run(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    now = runner.args["now_fn"]()
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    write_tournament_batch(_batch(_match(2, "bb")), trino=runner.bronze)
    original = runner.client.fetch_json

    def interrupted(url, endpoint, params, **kwargs):
        if "/events/1/" in url and params.get("page") == "2":
            raise LaneClosed("deadline during match")
        return original(url, endpoint, params, **kwargs)

    runner.client.fetch_json = interrupted
    assert deep.run_deep(**runner.args)["reason"] == "deadline during match"
    runner.client.calls.clear()
    runner.client.fetch_json = original
    assert deep.run_deep(**runner.args)["completed"] == 1
    assert all("/events/2/" in url for url, _ in runner.client.calls)


def test_completed_prefix_never_starves_new_matches_across_bounded_runs(runner):
    # #1986: SQL time is the budget; completed matches must not be re-read each run.
    from scrapers.espn.deep_store import Depth, save_depth
    now = runner.args["now_fn"]()
    clock = [now]
    runner.args.update(now_fn=lambda: clock[0])
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=now))
    for event_id in range(2, 4):
        write_tournament_batch(_batch(_match(event_id, str(event_id))), trino=runner.bronze)
    assert deep.run_deep(**runner.args)["completed"] == 3
    for event_id in range(4, 8):
        write_tournament_batch(_batch(_match(event_id, str(event_id))), trino=runner.bronze)
    original = runner.bronze.execute_query
    team_reads = []

    def timed(sql, params=None):
        clock[0] += timedelta(seconds=1)
        if "espn_team_stats" in sql:
            clock[0] += timedelta(seconds=10)
            team_reads.append(sql)
        return original(sql, params)

    runner.bronze.execute_query = timed
    completed = []
    for _ in range(4):
        runner.args["deadline"] = clock[0] + timedelta(seconds=25)
        completed.append(deep.run_deep(**runner.args)["completed"])
    assert completed == [1, 1, 1, 1]
    stored = {row["event_id"]: row["deep_state"] for row in runner.bronze.tables["espn_match"]}
    assert stored == dict.fromkeys(range(1, 8), "completed")


def _deep(row):
    value = row["deep_stats_json"]
    return json.loads(value) if isinstance(value, str) else None


def _played(trino, event_id=1):
    return {(row["team_id"], row["athlete_id"]) for row in trino.tables["espn_match_lineup"]
            if row["event_id"] == event_id and (row["starter"] or row["subbed_in"])}


def _player_urls(calls):
    return [url for url, _ in calls if "/roster" in url]


def test_players_follow_first_stage_and_only_played_are_requested(runner):
    report = deep.run_deep(**runner.args)
    assert report["completed"] == 1 and report["players_completed"] == 1
    urls_ = [url for url, _ in runner.client.calls]
    first_player = min(index for index, url in enumerate(urls_) if "/roster" in url)
    assert all("/roster" not in url for url in urls_[:first_player])
    assert any(url.endswith("statistics") for url in urls_[:first_player])
    played = _played(runner.bronze)
    requested = {int(url.split("/roster/")[1].split("/")[0]) for url in urls_ if "/roster/" in url}
    assert requested == {athlete for _, athlete in played}
    assert sum(url.endswith("/roster") for url in urls_) == 2
    lineup = runner.bronze.tables["espn_match_lineup"]
    filled = {(row["team_id"], row["athlete_id"]) for row in lineup if _deep(row)}
    assert filled == played
    envelope = next(_deep(row) for row in lineup if _deep(row))
    assert envelope["parser_version"] == "espn-deep-v2" and envelope["has_xg"] is True
    assert envelope["manifest"]["raw_uri"]
    for row in runner.bronze.tables["espn_team_stats"]:
        team = json.loads(row["deep_stats_json"])
        assert team["players_state"] == "completed"
        assert team["unused"] == sorted(r["athlete_id"] for r in lineup if r["team_id"] == row["team_id"]
                                        and not (r["starter"] or r["subbed_in"]))
        assert len(team["roster_manifest"]) == 1
    before = len(runner.client.calls)
    assert deep.run_deep(**runner.args)["players_completed"] == 0
    assert len(runner.client.calls) == before


@pytest.mark.parametrize("fault", ["foreign", "duplicate", "other_athlete"])
def test_player_identity_errors_defer_without_marker(runner, fault):
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        if url.endswith("/roster") and "/competitors/359/" in url:
            entries = result.json_data["entries"]
            if fault == "foreign":
                entries[0]["playerId"] = 999999
            elif fault == "duplicate":
                entries.append(entries[0])
        if fault == "other_athlete" and "/roster/" in url:
            result.json_data = player_body(999999)
        return result

    runner.client.fetch_json = content
    report = deep.run_deep(**runner.args)
    assert report["completed"] == 1
    assert report["players_failed"] == 1 and report["players_completed"] == 0
    assert not any(_deep(row) for row in runner.bronze.tables["espn_match_lineup"])
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "pending"
               for row in runner.bronze.tables["espn_team_stats"])
    assert runner.conn.execute("SELECT event_id FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == [(1,)]
    if fault != "other_athlete":
        assert not any("/roster/" in url for url, _ in runner.client.calls)
    # Deferred for a day, then a repaired source completes.
    runner.client.calls.clear()
    deep.run_deep(**runner.args)
    assert not _player_urls(runner.client.calls)
    later = runner.args["now_fn"]() + timedelta(days=1)
    runner.args.update(now_fn=lambda: later, deadline=later + timedelta(minutes=12))
    runner.client.fetch_json = original
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == []


def test_interrupted_players_resume_from_raw_without_deferral(runner):
    original = runner.client.fetch_json
    seen = []

    def interrupted(url, endpoint, params, **kwargs):
        if "/roster/" in url and url not in seen:
            seen.append(url)
            if len(seen) == 5:
                raise LaneClosed("deadline during players")
        return original(url, endpoint, params, **kwargs)

    runner.client.fetch_json = interrupted
    assert deep.run_deep(**runner.args)["reason"] == "deadline during players"
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "pending"
               for row in runner.bronze.tables["espn_team_stats"])
    assert not any(_deep(row) for row in runner.bronze.tables["espn_match_lineup"])
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == []
    lineup_rows = len(runner.bronze.tables["espn_match_lineup"])
    # The very next run (no day passes) finishes the match from raw plus the rest.
    flushes = runner.client.flushes
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    urls_ = _player_urls(runner.client.calls)
    assert len(urls_) == len(set(urls_)) == 2 + len(_played(runner.bronze))
    assert runner.client.flushes - flushes >= len(_played(runner.bronze))
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == []
    assert len(runner.bronze.tables["espn_match_lineup"]) == lineup_rows
    assert len(runner.bronze.tables["espn_team_stats"]) == 2


def test_stale_player_raw_is_fetched_again(runner):
    deep.run_deep(**runner.args)
    for row in runner.bronze.tables["espn_team_stats"]:
        envelope = json.loads(row["deep_stats_json"])
        row["deep_stats_json"] = json.dumps({**envelope, "players_state": "pending"})
    runner.client.calls.clear()
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    assert not _player_urls(runner.client.calls)
    later = runner.args["now_fn"]() + deep.PLAYER_RAW_TTL + timedelta(minutes=1)
    runner.args.update(now_fn=lambda: later, deadline=later + timedelta(minutes=12))
    for row in runner.bronze.tables["espn_team_stats"]:
        envelope = json.loads(row["deep_stats_json"])
        row["deep_stats_json"] = json.dumps({**envelope, "players_state": "pending"})
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    assert len(_player_urls(runner.client.calls)) == 2 + len(_played(runner.bronze))


def test_not_applicable_players_requeue_after_lineup_is_captured(runner):
    runner.bronze.tables["espn_match"][0]["lineup_state"] = "valid_empty"
    assert deep.run_deep(**runner.args)["players_not_applicable"] == 1
    # A recheck Summary captures the lineup; carry keeps not_applicable.
    write_tournament_batch(_batch(_match(1, "aa")), trino=runner.bronze)
    assert runner.bronze.tables["espn_match"][0]["lineup_state"] == "captured"
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "not_applicable"
               for row in runner.bronze.tables["espn_team_stats"])
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "completed"
               for row in runner.bronze.tables["espn_team_stats"])
    assert {(row["team_id"], row["athlete_id"]) for row in runner.bronze.tables["espn_match_lineup"]
            if _deep(row)} == _played(runner.bronze)


def test_players_publication_repeat_and_summary_preserve_lineup_statistics():
    trino, payload = fixture_bronze()
    publish(trino, payload)
    lineup = trino.tables["espn_match_lineup"]
    rosters = {team: {row["athlete_id"]: bool(row["starter"] or row["subbed_in"])
                      for row in lineup if row["team_id"] == team} for team in {r["team_id"] for r in lineup}}
    players = {key: (parser.player_statistics(player_body(key[1]), key[1]), {"athlete_id": key[1]})
               for key in _played(trino)}
    manifest = [{"team_id": team, "raw_uri": "s3://roster"} for team in rosters]
    arguments = dict(trino=trino, slug="eng.1", year=2020, event_id=1, rosters=rosters,
                     players=players, manifest=manifest, has_xg=True)
    assert deep.publish_players(**arguments)
    assert [call["table"] for call in trino.calls[-2:]] == ["espn_match_lineup", "espn_team_stats"]
    rows = deepcopy(trino.tables["espn_match_lineup"])
    assert not deep.publish_players(**arguments)
    assert trino.tables["espn_match_lineup"] == rows
    write_tournament_batch(_batch(payload), trino=trino)
    after = {(row["team_id"], row["athlete_id"]): _deep(row) for row in trino.tables["espn_match_lineup"]}
    assert after == {(row["team_id"], row["athlete_id"]): _deep(row) for row in rows}
    assert len(after) == len(rows) and sum(map(bool, after.values())) == len(_played(trino))
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "completed"
               for row in trino.tables["espn_team_stats"])


def _expected_values(body):
    return [stat["value"] for category in body["splits"]["categories"] for stat in category["stats"]
            if stat["name"].startswith("expected")]


@pytest.mark.parametrize("has_xg", [None, False, True])
def test_player_expected_statistics_follow_season_support(has_xg):
    trino, payload = fixture_bronze()
    publish(trino, payload, support=has_xg)
    lineup = trino.tables["espn_match_lineup"]
    rosters = {team: {row["athlete_id"]: bool(row["starter"] or row["subbed_in"])
                      for row in lineup if row["team_id"] == team} for team in {r["team_id"] for r in lineup}}
    def body(athlete):
        # One real zero next to positive source values.
        source = player_body(athlete)
        next(stat for category in source["splits"]["categories"] for stat in category["stats"]
             if stat["name"] == "expectedAssistsOpenPlay")["value"] = 0.0
        return source

    real = _expected_values(body(1))
    assert len(real) == 10 and 0.0 in real and any(value > 0 for value in real)
    players = {key: (parser.player_statistics(body(key[1]), key[1]), {"athlete_id": key[1]})
               for key in _played(trino)}
    assert deep.publish_players(trino=trino, slug="eng.1", year=2020, event_id=1, rosters=rosters,
                                players=players, manifest=[], has_xg=has_xg)
    for row in trino.tables["espn_match_lineup"]:
        if _deep(row):
            stored = _expected_values(_deep(row)["statistics"])
            assert stored == (real if has_xg is True else [None] * len(real))


def test_unused_substitute_probe_and_players_confirm_xg(runner):
    from scrapers.espn.deep_store import Depth, save_depth
    unused = parser.player_statistics(
        probe("core_player_statistics_eng1_740642_370_228298_unused.json"), 228298)
    assert parser.xg_support([unused]) is False
    roster = parser.parse_roster(probe("core_roster_eng1_401879300_384.json"))
    assert len(roster) == 20 and sum(roster.values()) == 16
    # Team bodies carry only placeholders; positive player xG proves season support.
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", checked_at=runner.args["now_fn"]()))
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        if url.endswith("statistics"):
            result.json_data = stats(0.0)
        return result

    runner.client.fetch_json = content
    report = deep.run_deep(**runner.args)
    assert report["players_completed"] == 1
    assert runner.conn.execute("SELECT has_xg FROM iceberg.ops.espn_depth_v1").fetchall() == [(True,)]
    stored = [_deep(row) for row in runner.bronze.tables["espn_match_lineup"] if _deep(row)]
    assert all(entry["has_xg"] is True and any(_expected_values(entry["statistics"])) for entry in stored)


def test_match_without_captured_lineup_is_not_applicable_without_requests(runner):
    runner.bronze.tables["espn_match"][0]["lineup_state"] = "valid_empty"
    report = deep.run_deep(**runner.args)
    assert report["completed"] == 1 and report["players_not_applicable"] == 1
    assert not _player_urls(runner.client.calls)
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "not_applicable"
               for row in runner.bronze.tables["espn_team_stats"])


@pytest.mark.parametrize("stop", ["debt", "stop_file", "deadline"])
def test_players_respect_check(runner, stop):
    original = runner.client.fetch_json
    now = runner.args["now_fn"]()

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        if url.endswith("/roster"):
            if stop == "debt":
                runner.bronze.debt = [(1,)]
                # Advance past the 60 s live-debt refresh interval so check() re-queries.
                runner.args["now_fn"] = lambda: now + deep.LIVE_DEBT_REFRESH_INTERVAL
            elif stop == "stop_file":
                runner.args["stop_file"].touch()
            else:
                runner.args["now_fn"] = lambda: now + timedelta(hours=1)
        return result

    runner.client.fetch_json = content
    runner.args["now_fn"] = lambda: now
    arguments = dict(runner.args)
    arguments["now_fn"] = lambda: runner.args["now_fn"]()
    report = deep.run_deep(**arguments)
    assert report["completed"] == 1 and report["players_completed"] == 0
    assert sum(url.endswith("/roster") for url in _player_urls(runner.client.calls)) == 1
    assert not any("/roster/" in url for url, _ in runner.client.calls)
    assert report["reason"] in ("live debt or unknown live state", "stop file", "deadline")


def test_report_counts_player_stage_requests_and_bytes(runner):
    from scrapers.espn.transport_contracts import EndpointType, RequestLedgerEntry
    runner.client.ledger = []
    original = runner.client.fetch_json

    def content(url, endpoint, params, **kwargs):
        result = original(url, endpoint, params, **kwargs)
        runner.client.ledger.append(RequestLedgerEntry(
            "fp", EndpointType.parse(endpoint), 1, 200, 2048, 0, 1.0, None, None, "fetched"))
        return result

    runner.client.fetch_json = content
    report = deep.run_deep(**runner.args)
    stage = sum("/roster" in url for url, _ in runner.client.calls)
    assert stage == 2 + len(_played(runner.bronze))
    assert report["players_requests"] == stage
    assert report["players_direct_bytes"] == stage * 2048
    assert report["requests_per_players_match"] == stage
    assert report["kb_per_players_match"] == stage * 2
    assert report["requests"] == len(runner.client.calls)


def test_players_wait_for_first_stage_marker_and_raw_flush(runner):
    trino = runner.bronze
    original_insert = trino.insert_dataframe_atomic

    def no_marker(schema, table, frame, **kwargs):
        if table == "espn_match":
            raise RuntimeError("interrupted marker")
        return original_insert(schema, table, frame, **kwargs)

    trino.insert_dataframe_atomic = no_marker
    with pytest.raises(RuntimeError):
        publish(trino, fixture_bronze()[1])
    trino.insert_dataframe_atomic = original_insert
    runner.client.failed_page = True
    assert deep.run_deep(**runner.args)["failed"] == 1
    # Team rows say players pending, but the match marker is not completed.
    assert not _player_urls(runner.client.calls)
    events = []
    original_flush = runner.client.flush
    runner.client.flush = lambda: events.append("flush") or original_flush()

    def recorded(schema, table, frame, **kwargs):
        events.append(table)
        return original_insert(schema, table, frame, **kwargs)

    trino.insert_dataframe_atomic = recorded
    runner.client.failed_page = False
    later = runner.args["now_fn"]() + timedelta(days=1)
    runner.args.update(now_fn=lambda: later, deadline=later + timedelta(minutes=12))
    assert deep.run_deep(**runner.args)["players_completed"] == 1
    lineup = events.index("espn_match_lineup")
    assert "flush" in events[events.index("espn_match") + 1:lineup]


@pytest.mark.parametrize("corruption", ["invalid_json", "unparsable"])
def test_unreadable_cached_player_body_is_fetched_again(runner, corruption):
    from scrapers.espn.transport_contracts import InvalidJsonError
    original = runner.client.fetch_json
    target = []

    def poisoned(url, endpoint, params, force_refresh=True, **kwargs):
        if "/roster/" in url and not target:
            target.append(url)
        if url in target and not force_refresh and any(key[0] == url for key in runner.client.raw):
            if corruption == "invalid_json":
                raise InvalidJsonError("Cached ESPN raw body is not valid JSON")
            runner.client.raw[next(key for key in runner.client.raw if key[0] == url)].json_data = {"splits": None}
        return original(url, endpoint, params, force_refresh=force_refresh, **kwargs)

    runner.client.fetch_json = poisoned
    # A fresh cached body, unreadable on replay: the stage requests it again at once.
    first = deep.run_deep(**runner.args)
    assert first["players_completed"] == 1
    for row in runner.bronze.tables["espn_team_stats"]:
        row["deep_stats_json"] = json.dumps({**json.loads(row["deep_stats_json"]), "players_state": "pending"})
    runner.client.calls.clear()
    report = deep.run_deep(**runner.args)
    assert report["players_completed"] == 1 and report["players_failed"] == 0
    assert _player_urls(runner.client.calls) == target
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == []


def test_deep_attempt_publication_never_waits_for_the_publish_lock(runner):
    calls = []
    runner.client.flush_attempts = lambda conn, **kwargs: calls.append(kwargs) or 0
    deep.run_deep(**runner.args)
    assert calls == [dict(blocking=False)]


def test_deep_plan_sql_executes_in_duckdb_and_classifies_single_scan():
    import duckdb
    from scrapers.espn.bronze_schema import BRONZE_DATABASE, MATCH_TABLE, TABLES, TEAM_STATS_TABLE
    from scrapers.espn.trino_budget import statement_keys
    from scrapers.espn.trino_manager import EspnTrinoTableManager

    mgr = object.__new__(EspnTrinoTableManager)
    now = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)
    plan_sql, plan_params, combined = deep._build_deep_plan_query(
        ["eng.1", "esp.1", "bra.1"], now,
        probe_editions=[("esp.1", 2026), ("bra.1", 2026)],
        full_editions=[("eng.1", 2026)],
    )
    assert combined is True
    assert statement_keys(plan_sql) == {"scan:iceberg.bronze.espn_match"}

    conn = duckdb.connect(":memory:")
    try:
        conn.execute("ATTACH ':memory:' AS iceberg")
        conn.execute(f"CREATE SCHEMA iceberg.{BRONZE_DATABASE}")
        for table in (MATCH_TABLE, TEAM_STATS_TABLE):
            schema = TABLES[table]
            types = mgr.arrow_schema_to_trino(schema)
            cols = ", ".join(f'"{name}" {types[name]}' for name in schema.names)
            conn.execute(f"CREATE TABLE iceberg.{BRONZE_DATABASE}.{table} ({cols})")

        # Empty table -> single sentinel row with is_debt=0 and NULL event_id.
        rows = conn.execute(plan_sql, plan_params).fetchall()
        assert rows == [(0, None, None, None, None, None, None, None)]

        # Populate: eng.1 (full) gets 2 matches; esp.1 (probe) gets 2 matches -> only lowest id returned;
        # bra.1 (probe) has 0 matches; ger.1 (unrequested) is excluded.
        pub = datetime(2026, 12, 7, 12, 0)
        kickoff_old = datetime(2026, 12, 1, 15, 0)
        conn.execute(
            "INSERT INTO iceberg.bronze.espn_match "
            "(competition_slug, season_year, event_id, home_team_id, away_team_id, "
            "played_final, first_published_at, duplicate_of, deep_state, lineup_state, kickoff) VALUES "
            "('eng.1', 2026, 10, 1, 2, true, ?, NULL, 'completed', 'captured', ?), "
            "('eng.1', 2026, 11, 3, 4, true, ?, NULL, 'pending', 'captured', ?), "
            "('esp.1', 2026, 20, 5, 6, true, ?, NULL, 'pending', 'captured', ?), "
            "('esp.1', 2026, 21, 7, 8, true, ?, NULL, 'pending', 'captured', ?), "
            "('ger.1', 2026, 30, 9, 10, true, ?, NULL, 'pending', 'captured', ?)",
            [pub, kickoff_old] * 5,
        )
        rows = conn.execute(plan_sql, plan_params).fetchall()
        assert [(r[0], r[1], r[2], r[3], r[6]) for r in rows] == [
            (0, "eng.1", 2026, 10, "completed"),
            (0, "eng.1", 2026, 11, "pending"),
            (0, "esp.1", 2026, 20, "pending"),
        ]

        # Insert a live debt match (unpublished 24h ago) -> is_debt=1 returned first.
        debt_kickoff = (now - timedelta(hours=24)).replace(tzinfo=None)
        conn.execute(
            "INSERT INTO iceberg.bronze.espn_match "
            "(competition_slug, season_year, event_id, played_final, first_published_at, "
            "duplicate_of, terminal_nonplayed, status, kickoff) VALUES "
            "('esp.1', 2026, 99, false, NULL, NULL, false, 'STATUS_SCHEDULED', ?)",
            [debt_kickoff],
        )
        debt_rows = conn.execute(plan_sql, plan_params).fetchall()
        assert debt_rows[0][0] == 1

        # Verify _load_team_stats_summary SQL classification.
        summary_sql = (
            "SELECT competition_slug, season_year, event_id, count(*) AS team_rows, "
            "count_if(deep_stats_json IS NOT NULL "
            "AND json_extract_scalar(deep_stats_json, '$.has_xg') = 'true') AS xg_true_rows, "
            "count_if(json_extract_scalar(deep_stats_json, '$.players_state') = 'pending') AS players_pending_rows, "
            "count_if(json_extract_scalar(deep_stats_json, '$.players_state') = 'not_applicable') AS players_na_rows "
            "FROM iceberg.bronze.espn_team_stats "
            "WHERE (competition_slug, season_year) IN (VALUES (?, ?)) "
            "GROUP BY competition_slug, season_year, event_id"
        )
        assert statement_keys(summary_sql) == {"scan:iceberg.bronze.espn_team_stats"}
    finally:
        conn.close()


def test_deep_queue_advances_under_real_60s_trino_budget(runner, tmp_path):
    """#1986 / #2130: under real 60 s per-table TrinoBudget, bounded 2-min runs
    map unprobed/waiting leagues and advance new full matches instead of stalling at 0."""
    from types import SimpleNamespace
    from scrapers.espn.deep_store import Depth, save_depth
    from scrapers.espn.trino_budget import statement_keys
    from scrapers.whoscored.trino_budget import TrinoBudget

    now = datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc)
    mono = [1000.0]

    def current_utc():
        return now + timedelta(seconds=mono[0] - 1000.0)

    def advance(seconds):
        mono[0] += seconds

    budget = TrinoBudget(tmp_path / "trino-budget", clock=lambda: mono[0], sleep=advance)

    # 12 targets: 4 already classified (light/medium), 3 waiting (0 matches),
    # 4 unprobed (have matches -> mapped in probe pass), 1 full (eng.1 with 2 completed + 2 pending).
    light_slugs = [f"aaa.light{i}" for i in range(4)]
    waiting_slugs = [f"aab.wait{i}" for i in range(3)]
    probe_slugs = [f"aac.probe{i}" for i in range(4)]
    all_slugs = sorted([*light_slugs, *waiting_slugs, *probe_slugs, "zzz.eng.1"])

    for slug in light_slugs:
        save_depth(runner.conn, Depth(slug, 2020, 14, "light", checked_at=now - timedelta(days=2)))
    save_depth(runner.conn, Depth("zzz.eng.1", 2020, 1450, "full", True, 1, now - timedelta(days=2)))

    # Replace initial eng.1 match with zzz.eng.1 (2 completed + 2 pending) and 1 match per probe_slug.
    runner.bronze.tables["espn_match"].clear()
    runner.bronze.tables["espn_team_stats"].clear()
    runner.bronze.tables["espn_match_lineup"].clear()
    runner.bronze.tables["espn_match_events"].clear()
    runner.bronze.strict_editions = True

    from dataclasses import replace as dc_replace

    def add_match(slug, event_id, deep_state="pending"):
        payload = _match(event_id, f"h{event_id}")
        payload = dc_replace(
            payload,
            schedule=dc_replace(payload.schedule, competition_slug=slug),
        )
        batch = _batch(payload)
        batch = type(batch)(competition_slug=slug, season_year=2020, matches=batch.matches)
        write_tournament_batch(batch, trino=runner.bronze)
        if deep_state == "completed":
            for row in runner.bronze.tables["espn_match"]:
                if row["competition_slug"] == slug and row["event_id"] == event_id:
                    row["deep_state"] = "completed"
            for row in runner.bronze.tables["espn_team_stats"]:
                if row["competition_slug"] == slug and row["event_id"] == event_id:
                    row["deep_stats_json"] = json.dumps({"has_xg": True, "players_state": "completed"})

    add_match("zzz.eng.1", 1, deep_state="completed")
    add_match("zzz.eng.1", 2, deep_state="completed")
    add_match("zzz.eng.1", 3, deep_state="pending")
    add_match("zzz.eng.1", 4, deep_state="pending")
    for idx, slug in enumerate(probe_slugs, start=100):
        add_match(slug, idx, deep_state="pending")

    # Wrap Bronze Trino reads/writes and DuckDB conn writes with real 60 s TrinoBudget!
    orig_exec = runner.bronze.execute_query
    orig_insert = runner.bronze.insert_dataframe_atomic

    def budgeted_query(sql, params=None):
        keys = statement_keys(sql)
        with budget.statement(keys):
            mono[0] += 0.2
            return orig_exec(sql, params)

    def budgeted_insert(schema, table, frame, **kwargs):
        keys = {f"commit:iceberg.{schema}.{table}", f"scan:iceberg.{schema}.{table}"}
        with budget.statement(keys):
            mono[0] += 0.5
            return orig_insert(schema, table, frame, **kwargs)

    runner.bronze.execute_query = budgeted_query
    runner.bronze.insert_dataframe_atomic = budgeted_insert

    class BudgetConn:
        def __init__(self, inner):
            self._inner = inner

        def cursor(self):
            inner_cur = self._inner.cursor()

            class Cur:
                def execute(self, sql, *a, **k):
                    keys = statement_keys(sql)
                    with budget.statement(keys):
                        mono[0] += 0.2
                        return inner_cur.execute(sql, *a, **k)

                def fetchall(self):
                    return inner_cur.fetchall()

                def close(self):
                    return inner_cur.close()

            return Cur()

    orig_fetch = runner.client.fetch_json

    def fast_fetch(url, endpoint, params, **kwargs):
        mono[0] += 1.0
        result = orig_fetch(url, endpoint, params, **kwargs)
        if any(f"/leagues/{slug}/" in url for slug in probe_slugs) and params.get("limit") == "1":
            result.json_data = page(1, count=14, size=1)
        return result

    runner.client.fetch_json = fast_fetch
    runner.args["denominator"] = SimpleNamespace(
        targets=lambda: set(all_slugs),
        live_targets=lambda: set(all_slugs),
        row=lambda slug: SimpleNamespace(current_season_year=2020),
    )
    runner.args["conn"] = BudgetConn(runner.conn)
    runner.args["now_fn"] = current_utc

    # Simulate 3 scheduled runs spaced 30 min apart, each with the exact 2-min deep budget.
    reports = []
    for run_idx in range(3):
        mono[0] = 1000.0 + run_idx * 1800.0
        runner.args["deadline"] = current_utc() + timedelta(minutes=2)
        reports.append(deep.run_deep(**runner.args))

    # Run 1 maps all 4 unprobed leagues, records all 3 waiting leagues, and completes match 3!
    assert reports[0]["mapped"] == 4
    assert reports[0]["waiting"] == 3
    assert reports[0]["completed"] >= 1
    assert sum(r["completed"] for r in reports) == 2
    eng_states = {
        row["event_id"]: row["deep_state"]
        for row in runner.bronze.tables["espn_match"]
        if row["competition_slug"] == "zzz.eng.1"
    }
    assert eng_states == {1: "completed", 2: "completed", 3: "completed", 4: "completed"}
    # Already-completed matches 1 and 2 were never requested.
    assert not any("/events/1/" in url or "/events/2/" in url for url, _ in runner.client.calls)
    # Waiting and probed leagues were persisted in espn_depth_v1.
    stored_depths = dict(runner.conn.execute(
        "SELECT competition_slug, coalesce(deep_level, error) FROM iceberg.ops.espn_depth_v1"
    ).fetchall())
    for slug in probe_slugs:
        assert stored_depths[slug] == "light"
    for slug in waiting_slugs:
        assert stored_depths[slug] == "waiting for a published played match"


def test_mid_run_lineup_capture_skips_without_day_deferral(runner):
    """If Summary captures a lineup between plan snapshot and publish_players,
    run_deep skips marking not_applicable without failing or deferring 24 h."""
    runner.bronze.tables["espn_match"][0]["lineup_state"] = "valid_empty"
    orig_publish = deep.publish_players

    def race_publish(*, trino, slug, year, event_id, rosters, **kwargs):
        if rosters is None:
            # Concurrent Summary captured the lineup before edition_lock was taken.
            write_tournament_batch(_batch(_match(1, "aa")), trino=trino)
        return orig_publish(trino=trino, slug=slug, year=year, event_id=event_id, rosters=rosters, **kwargs)

    # First run: Stage 1 completes, players_for sees stale valid_empty, skips without error/retry.
    monkey_orig = deep.publish_players
    deep.publish_players = race_publish
    try:
        report1 = deep.run_deep(**runner.args)
    finally:
        deep.publish_players = monkey_orig
    assert report1["completed"] == 1
    assert report1["players_not_applicable"] == 0
    assert report1["players_failed"] == 0
    assert runner.conn.execute("SELECT * FROM iceberg.ops.espn_deep_player_retry_v1").fetchall() == []
    assert all(json.loads(row["deep_stats_json"])["players_state"] == "pending"
               for row in runner.bronze.tables["espn_team_stats"])
    # Very next run (no 24 h delay) sees lineup_state='captured' and completes player stats.
    report2 = deep.run_deep(**runner.args)
    assert report2["players_completed"] == 1
    assert report2["players_failed"] == 0


def test_replace_passes_object_dtype_for_replace_frame():
    seen = {}

    def fake_replace_frame(trino, table, frame, **kwargs):
        if table == PLAYS_TABLE:
            seen["dtypes"] = dict(frame.dtypes)
            seen["team_ids"] = list(frame["team_id"])
        return len(frame)

    trino, payload = fixture_bronze()
    raw = payload.raw
    teams = {row.team_id: (stats(0.2), raw) for row in payload.summary.matchsheet}
    plays = [
        ({"id": str(index + 1), "team": {"id": "359"} if index else None, "expectedGoals": 0.0}, raw)
        for index in range(1000)
    ]
    assert deep.publish_deep(
        trino=trino, slug="eng.1", year=2020, event_id=1,
        plays=plays, teams=teams, manifest=[{"raw_uri": raw.raw_uri}], has_xg=True,
        replace_frame=fake_replace_frame,
    )
    # Without dtype=object, nullable int team_id (None + 359) would coerce to float64 (359.0).
    assert seen["dtypes"]["team_id"] == object
    assert seen["team_ids"][0] is None and type(seen["team_ids"][1]) is int and seen["team_ids"][1] == 359


def _publish_stage1(trino, payload, support=True):
    raw = payload.raw
    teams = {row.team_id: (stats(0 if row.home_away == "home" else 0.2), raw)
             for row in payload.summary.matchsheet}
    plays = [({"id": str(index + 1), "expectedGoals": 0.0}, raw) for index in range(1000)]
    return deep.publish_deep(
        trino=trino, slug="eng.1", year=2020, event_id=payload.schedule.event_id,
        plays=plays, teams=teams, manifest=[{"raw_uri": raw.raw_uri}], has_xg=support,
    )


def test_run_deep_batches_multiple_stage2_players_matches_into_one_write(runner):
    """Stage 2 publishes up to DEEP_PLAYERS_BATCH same-edition matches in one lineup + team_stats write."""
    from scrapers.espn.deep_store import Depth, save_depth

    trino = runner.bronze
    trino.tables = {name: [] for name in trino.tables}
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", has_xg=True, checked_at=runner.args["now_fn"]()))
    payloads = [_match(eid, "aa") for eid in (1, 2, 3)]
    write_tournament_batch(_batch(*payloads), trino=trino)
    for payload in payloads:
        _publish_stage1(trino, payload, support=True)
    trino.calls.clear()

    report = deep.run_deep(**runner.args)

    assert report["players_completed"] == 3 and report["players_failed"] == 0
    lineup_writes = [c for c in trino.calls if c["table"] == "espn_match_lineup"]
    team_writes = [c for c in trino.calls if c["table"] == "espn_team_stats"]
    # All 3 matches committed in ONE lineup write + ONE team_stats write (instead of 3 each).
    assert len(lineup_writes) == 1
    assert len(team_writes) == 1
    assert team_writes[0]["rows"] == 6
    assert all(
        json.loads(row["deep_stats_json"])["players_state"] == "completed"
        for row in trino.tables["espn_team_stats"]
    )


def test_publish_players_batch_isolates_single_match_validation_error(runner):
    """If one match in a player batch fails validation, healthy siblings still publish."""
    from scrapers.espn.deep_store import Depth, save_depth

    trino = runner.bronze
    trino.tables = {name: [] for name in trino.tables}
    save_depth(runner.conn, Depth("eng.1", 2020, 1000, "full", has_xg=True, checked_at=runner.args["now_fn"]()))
    payloads = [_match(1, "aa"), _match(2, "aa")]
    write_tournament_batch(_batch(*payloads), trino=trino)
    for payload in payloads:
        _publish_stage1(trino, payload, support=True)
    # Corrupt match 1's deep_state right before publish_players_batch runs to force batch fallback.
    orig_batch = deep.publish_players_batch

    def corrupt_and_batch(**kwargs):
        for row in trino.tables["espn_match"]:
            if row["event_id"] == 1:
                row["deep_state"] = "pending"
        return orig_batch(**kwargs)

    deep.publish_players_batch = corrupt_and_batch
    try:
        report = deep.run_deep(**runner.args)
    finally:
        deep.publish_players_batch = orig_batch

    assert report["players_completed"] == 1
    assert report["players_failed"] == 1
    by_eid = {
        row["event_id"]: json.loads(row["deep_stats_json"])["players_state"]
        for row in trino.tables["espn_team_stats"]
    }
    assert by_eid == {1: "pending", 2: "completed"}
