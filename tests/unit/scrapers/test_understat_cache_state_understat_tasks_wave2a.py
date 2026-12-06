"""Wave 2A contract-preserving runtime hardening tests for Understat Bronze (#2559)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import numpy as np
import pandas as pd
import pytest

from scrapers.understat import (
    UnderstatCatalog,
    UnderstatClient,
    UnderstatScraper,
    UnderstatSource,
    anomalies,
    cache_state,
    catalog,
    criterion,
    enrichment,
    manifest,
    match_html,
    migrate_1440,
    parsers,
    quality,
)
from scrapers.understat.manifest import (
    UNDERSTAT_ENTITIES,
    ManifestStatus,
    ScopeAttempt,
    ScopeKey,
    UnderstatManifestRepository,
)
from scrapers.understat.parsers import UnderstatSchemaDrift


@pytest.fixture
def _airflow_stubs():
    # Standalone runs of this scraper suite do not collect tests/unit/dags;
    # install stubs at execution time only so collection-time _has_airflow() stays clean.
    from tests.unit.dags.conftest import _install_airflow_stubs

    _install_airflow_stubs()


# ---------------------------------------------------------------------------
# W2A-1: Owned TrinoTableManager / repository teardown across scraper, CLI & migrate
# ---------------------------------------------------------------------------


def test_manifest_repository_close_respects_adapter_ownership(monkeypatch):
    owned_mgr = Mock()
    owned_writer = SimpleNamespace(_get_trino_manager=lambda: owned_mgr, _trino_manager=owned_mgr)
    monkeypatch.setattr("scrapers.base.iceberg_writer.IcebergWriter", lambda **_kw: owned_writer)

    with UnderstatManifestRepository.from_env() as repo:
        assert repo._get_query() is owned_mgr
    owned_mgr.close.assert_called_once_with()

    injected_mgr = Mock()
    injected_writer = SimpleNamespace(_trino_manager=injected_mgr)
    with UnderstatManifestRepository(writer=injected_writer, query=injected_mgr) as injected_repo:
        assert injected_repo._get_query() is injected_mgr
    injected_mgr.close.assert_not_called()

    # Caller-injected writer with query=None derives _query from writer._get_trino_manager()
    # and must NOT close the caller's _trino_manager on repo.close().
    caller_mgr = Mock()
    caller_writer = SimpleNamespace(_get_trino_manager=lambda: caller_mgr, _trino_manager=caller_mgr)
    with UnderstatManifestRepository(writer=caller_writer) as writer_only_repo:
        assert writer_only_repo._get_query() is caller_mgr
    caller_mgr.close.assert_not_called()


def test_scraper_close_tears_down_session_and_trino_manager_including_init_error(monkeypatch):
    trino_mgr = Mock()
    fake_writer = SimpleNamespace(_trino_manager=trino_mgr)
    monkeypatch.setattr("scrapers.base.base_scraper.IcebergWriter", lambda: fake_writer)

    session = Mock()
    client = UnderstatClient(session=session)
    with UnderstatScraper(leagues=["ENG-Premier League"], seasons=["2526"], client=client):
        pass
    session.close.assert_called_once_with()
    trino_mgr.close.assert_called_once_with()

    # Passing both source and client fails after super().__init__() and still closes writer manager,
    # without closing the caller's client session.
    session.reset_mock()
    trino_mgr.reset_mock()
    with pytest.raises(ValueError, match="either source or client"):
        UnderstatScraper(
            leagues=["ENG-Premier League"],
            seasons=["2526"],
            client=client,
            source=UnderstatSource(client),
        )
    trino_mgr.close.assert_called_once_with()
    session.close.assert_not_called()


def test_runner_closes_owned_repositories_and_propagates_clean_close_errors(monkeypatch, capsys):
    import dags.scripts.run_understat_scraper as runner

    repo = Mock()
    monkeypatch.setattr(
        "scrapers.understat.manifest.UnderstatManifestRepository.from_env",
        lambda: repo,
    )
    assert runner.main(["--bootstrap-manifest"]) == 0
    repo.bootstrap.assert_called_once_with()
    repo.close.assert_called_once_with()

    # Clean exit inside an enclosing except handler still propagates close() errors.
    repo.reset_mock()
    repo.close.side_effect = RuntimeError("repo close boom")
    try:
        raise KeyError("outer")
    except KeyError:
        with pytest.raises(RuntimeError, match="repo close boom"):
            runner.main(["--bootstrap-manifest"])

    # Early failure path closes owned repository quietly.
    repo.reset_mock()
    repo.close.side_effect = None
    repo.latest_attempt.return_value = None
    args = runner._argument_parser().parse_args(
        [
            "--mode",
            "current",
            "--league",
            "ENG-Premier League",
            "--season-slug",
            "2526",
            "--source-season-id",
            "2025",
            "--source-discovered",
            "true",
            "--output",
            "-",
        ]
    )
    runner._journal_early_failure(args, RuntimeError("boom"))
    repo.close.assert_called_once_with()
    capsys.readouterr()


def test_migrate_1440_main_closes_trino_manager(monkeypatch):
    mgr = Mock()
    mgr.execute_query.side_effect = [
        [("league", "varchar"), ("season", "varchar"), ("game_id", "bigint"), ("_batch_id", "varchar"),
         ("forecast_home_win", "varchar"), ("forecast_draw", "varchar"), ("forecast_away_win", "varchar")],
        [(0,)],
        [],
        [],
        [("CREATE TABLE iceberg.bronze.understat_schedule (\n  forecast_home_win varchar,\n  forecast_draw varchar,\n  forecast_away_win varchar\n)",)],
        [],
        [],
    ]
    monkeypatch.setattr(
        "scrapers.base.iceberg_writer.IcebergWriter",
        lambda: SimpleNamespace(_get_trino_manager=lambda: mgr),
    )
    migrate_1440.main(["--mode", "dry-run"])
    mgr.close.assert_called_once_with()


# ---------------------------------------------------------------------------
# W2A-2: UnderstatClient UTC ledger alignment, Response closing, init & cache repair
# ---------------------------------------------------------------------------


def test_client_uses_utc_date_for_json_and_html_ledgers_and_closes_responses(tmp_path, monkeypatch):
    # Validation failure before allocating requests.Session()
    monkeypatch.setattr("requests.Session", Mock(side_effect=AssertionError("Session leaked")))
    with pytest.raises(ValueError, match="max_attempts"):
        UnderstatClient(max_attempts=0)
    with pytest.raises(ValueError, match="requests_per_minute"):
        UnderstatClient(requests_per_minute=0)

    closed_tags: list[str] = []

    class _Resp:
        def __init__(self, tag: str, status_code: int, payload=None, headers=None, text=""):
            self.tag = tag
            self.status_code = status_code
            self._payload = payload
            self.headers = headers or {}
            self.text = text

        def json(self):
            return self._payload

        def close(self):
            closed_tags.append(self.tag)

    responses = [
        _Resp("cookie", 200, {}),
        _Resp("redirect", 302, headers={"Location": "/getStatData2"}),
        _Resp("retry429", 429, headers={"Retry-After": "Infinity"}),
        _Resp("stat200", 200, {"stat": []}),
        _Resp("html200", 200, text="<html>ok</html>"),
    ]
    session = SimpleNamespace(headers={}, get=lambda *_a, **_kw: responses.pop(0))
    # 2026-07-02 01:00+02:00 == 2026-07-01 23:00 UTC -> both JSON & HTML must use 2026-07-01!
    tz_plus2 = timezone(timedelta(hours=2))
    client = UnderstatClient(
        session=session,
        cache_dir=tmp_path,
        max_attempts=2,
        sleep=lambda _s: None,
        monotonic=lambda: 0.0,
        jitter=lambda *_: 0.0,
        now=lambda: datetime(2026, 7, 2, 1, 0, tzinfo=tz_plus2),
    )
    assert client.get_stat_data() == {"stat": []}
    assert client.get_match_html(101) == "<html>ok</html>"
    assert closed_tags == ["cookie", "redirect", "retry429", "stat200", "html200"]
    assert (tmp_path / "daily-http-2026-07-01.json").exists()
    assert not (tmp_path / "daily-http-2026-07-02.json").exists()
    assert client._parse_retry_after("Infinity") is None
    assert client._parse_retry_after("NaN") is None

    # Naive now() does not crash HTTP-date Retry-After parsing.
    naive_client = UnderstatClient(
        session=session,
        now=lambda: datetime(2026, 7, 1, 12, 0, 0),
    )
    assert naive_client._parse_retry_after("Wed, 01 Jul 2026 12:00:05 GMT") == 5.0


def test_client_repairs_corrupt_cache_file_when_force_refresh_false(tmp_path):
    (tmp_path / "match_555.json").write_text("{corrupt", encoding="utf-8")
    responses = [
        SimpleNamespace(status_code=200, json=lambda: {}, close=lambda: None),
        SimpleNamespace(status_code=200, json=lambda: {"shots": {}, "rosters": {}}, close=lambda: None),
    ]
    session = SimpleNamespace(headers={}, get=lambda *_a, **_kw: responses.pop(0))
    client = UnderstatClient(
        session=session,
        cache_dir=tmp_path,
        sleep=lambda _s: None,
        monotonic=lambda: 0.0,
    )
    assert client.get_match_data(555, force_refresh=False) == {"shots": {}, "rosters": {}}
    assert json.loads((tmp_path / "match_555.json").read_text(encoding="utf-8")) == {
        "shots": {},
        "rosters": {},
    }


# ---------------------------------------------------------------------------
# W2A-3: Durable NaN-free atomic JSON & main() unwritable --output resilience
# ---------------------------------------------------------------------------


def test_atomic_json_and_runner_reject_nan_and_handle_directory_output(tmp_path, monkeypatch, capsys):
    import dags.scripts.run_understat_scraper as runner

    target = tmp_path / "state.json"
    target.write_text('{"ok": true}', encoding="utf-8")
    with pytest.raises(ValueError):
        cache_state.atomic_json(target, {"bad": float("nan")})
    assert json.loads(target.read_text(encoding="utf-8")) == {"ok": True}
    assert list(tmp_path.iterdir()) == [target]

    with pytest.raises(ValueError):
        manifest._canonical_json({"bad": float("inf")})

    monkeypatch.setattr(
        runner,
        "run_scope",
        lambda _args: ({"status": "complete", "errors": []}, 0),
    )
    rc = runner.main(
        [
            "--mode",
            "current",
            "--league",
            "ENG-Premier League",
            "--season-slug",
            "2526",
            "--source-season-id",
            "2025",
            "--source-discovered",
            "true",
            "--output",
            str(tmp_path),
        ]
    )
    assert rc == 2
    printed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert any("output write failed" in err for err in printed["errors"])


# ---------------------------------------------------------------------------
# W2A-4: Damaged ledger / validated / confirmed cache resilience
# ---------------------------------------------------------------------------


def test_damaged_ledger_and_cache_files_never_crash_mandatory_work_or_catalog(tmp_path):
    cs = cache_state.CacheState(tmp_path)
    today = date(2026, 8, 10)
    ledger_path = tmp_path / f"daily-http-{today.isoformat()}.json"
    # Partial dict missing 'requests' and 'rotated' previously raised KeyError.
    ledger_path.write_text('{"html_requests": 1}', encoding="utf-8")
    cs.count_request(today)
    repaired = cache_state.read_json(ledger_path)
    assert repaired["requests"] == 1
    assert repaired["accounting_unreliable"] is True

    # Corrupt validated/match_*.json & confirmed/*.json entries are skipped cleanly.
    val_dir = tmp_path / "validated"
    conf_dir = tmp_path / "confirmed"
    val_dir.mkdir(parents=True, exist_ok=True)
    conf_dir.mkdir(parents=True, exist_ok=True)
    (val_dir / "match_1.json").write_text('{"identity": null, "checked_on": null}', encoding="utf-8")
    (val_dir / "match_2.json").write_text(
        '{"identity": ["ENG-Premier League", "bad", 2], "checked_on": "2026-08-01"}',
        encoding="utf-8",
    )
    (val_dir / "match_3.json").write_text(
        '{"identity": ["ENG-Premier League", 2025, 3], "checked_on": "2026-08-01", "match_date": 123}',
        encoding="utf-8",
    )
    (conf_dir / "EPL_bad.json").write_text('{"published": true}', encoding="utf-8")
    (conf_dir / "EPL_2025.json").write_text(
        '{"published": true, "last_match": "not-a-date", "checked_on": "bad", "quarantine_until": "bad"}',
        encoding="utf-8",
    )
    assert cs.rotation(today, mandatory=10) == set()

    cat = UnderstatCatalog(SimpleNamespace(cache_dir=tmp_path), today=today)
    scopes = cat.calendar_scopes(window=2, probe_next=True)
    assert any(s.league == "ENG-Premier League" for s in scopes)


# ---------------------------------------------------------------------------
# W2A-5 & W2A-6: HTML enrichment, match_html strict ints & ScopeAttempt gate
# ---------------------------------------------------------------------------


def test_parse_match_html_rejects_bool_and_float_fid_and_accepts_padded_zero():
    row = {"game_id": 100, "home_team_id": 10, "away_team_id": 20}
    players = pd.DataFrame(columns=["player_id", "team_id", "team_side", "yellow_cards", "red_cards"])

    def _html(fid_json: str) -> str:
        payload = f'{{"id":"100","h":"10","a":"20","fid":{fid_json}}}'
        return f"<script>var match_info = JSON.parse('{payload}');</script><div class='timeline-block'></div>"

    with pytest.raises(UnderstatSchemaDrift):
        match_html.parse_match_html(_html("true"), row, players)
    with pytest.raises(UnderstatSchemaDrift):
        match_html.parse_match_html(_html("1983568.9"), row, players)
    assert match_html.parse_match_html(_html('" 0 "'), row, players)["whoscored_game_id"] is None


def test_enrichment_handles_none_post_parse_attempt_naive_now_and_corrupt_queue(tmp_path):
    client = SimpleNamespace(cache_dir=tmp_path, get_match_html=lambda _g: None)
    root = tmp_path / "html_enrichment"
    root.mkdir(parents=True)
    (root / "activation.json").write_text('{"activated_at": "2026-09-01T00:00:00+00:00"}', encoding="utf-8")
    # Missing 'activated_at' / 'baseline' returns activation mismatch instead of KeyError.
    (root / "queue.json").write_text("{}", encoding="utf-8")
    repo = SimpleNamespace(
        catalog="iceberg",
        _execute=lambda *_a, **_kw: [
            ("ENG-Premier League", "2526", None, 999, "2026-09-02 15:00:00", 1, 2, "b1")
        ],
    )
    out = enrichment.run_enrichment(client, repo, now=datetime(2026, 9, 3, 12, 0))
    assert out == {"status": "waiting", "reason": "activation mismatch"}

    # Post-parse fence tolerates latest_attempt returning None without AttributeError.
    (root / "queue.json").write_text(
        json.dumps(
            {
                "activated_at": "2026-09-01T00:00:00",
                "baseline": [],
                "pending": ["100"],
                "games": {},
            }
        ),
        encoding="utf-8",
    )
    (root / "activation.json").write_text('{"activated_at": "2026-09-01T00:00:00"}', encoding="utf-8")
    valid_html = (
        "<script>var match_info = JSON.parse('{\"id\":\"100\",\"h\":\"10\",\"a\":\"20\",\"fid\":\"777\"}');</script>"
        "<div class='timeline-block'></div>"
    )
    client_ok = SimpleNamespace(cache_dir=tmp_path, get_match_html=lambda _g: valid_html)
    attempt = SimpleNamespace(status=ManifestStatus.COMPLETE, batch_id="b1")
    attempts = [attempt, None]

    def fake_execute(sql, params=()):
        if "understat_player_match_stats" in sql:
            return [(10, 501, "h", 0, 0)]
        return [("ENG-Premier League", "2526", 2025, 100, "2026-09-02 15:00:00", 10, 20, "b1")]

    repo2 = SimpleNamespace(
        catalog="iceberg",
        _execute=fake_execute,
        latest_attempt=lambda _s: attempts.pop(0),
        verify_physical_batch=lambda _a: True,
        _get_writer=lambda: SimpleNamespace(write_dataframe=Mock()),
    )
    res = enrichment.run_enrichment(client_ok, repo2, now=datetime(2026, 9, 3, 12, 0))
    assert res == {"status": "complete", "published": 0, "failed": 0}
    persisted_queue = cache_state.read_json(root / "queue.json")
    assert persisted_queue["games"]["ENG-Premier League/2526/100"]["failures"] == 0


def test_scope_attempt_rejects_bool_and_float_counts():
    base = {
        "scope": ScopeKey(league="ENG-Premier League", season="2526", source_season_id="2025"),
        "status": ManifestStatus.COMPLETE,
        "batch_id": "b1",
        "run_id": "r1",
        "attempt_id": "a1",
        "mode": "current",
        "parser_version": "v1",
        "entity_statuses": {e: ManifestStatus.COMPLETE for e in UNDERSTAT_ENTITIES},
        "row_counts": {e: 1 for e in UNDERSTAT_ENTITIES},
        "natural_key_counts": {e: 1 for e in UNDERSTAT_ENTITIES},
        "payload_hashes": {e: "h" for e in UNDERSTAT_ENTITIES},
    }
    with pytest.raises(ValueError, match="attempt_no"):
        ScopeAttempt(**{**base, "attempt_no": True})
    with pytest.raises(ValueError, match="row_counts"):
        ScopeAttempt(**{**base, "row_counts": {**base["row_counts"], "understat_schedule": True}})
    with pytest.raises(ValueError, match="natural_key_counts"):
        ScopeAttempt(**{**base, "natural_key_counts": {**base["natural_key_counts"], "understat_shots": 1.5}})


# ---------------------------------------------------------------------------
# W2A-7 & W2A-8: Parser BIGINT/0.0/strip/team-date guards & scrape_scope drift
# ---------------------------------------------------------------------------


def test_parser_bigint_precision_zero_xg_and_team_date_guards():
    # Exact >2^53 int preserved; >2^63-1 and underscore strings rejected.
    large_exact = (1 << 53) + 1
    assert parsers._integer(large_exact) == large_exact
    assert catalog._integer_field({"id": large_exact}, "id", "row") == large_exact
    for bad in (1 << 63, -(1 << 63) - 1, "1_000"):
        with pytest.raises(UnderstatSchemaDrift):
            parsers._integer(bad)

    # "0.0" xG on unplayed fixture stays has_data=False.
    scope = catalog.UnderstatScope("ENG-Premier League", "EPL", 1, "2526", 2025, False)
    sched = parsers.parse_schedule(
        {
            "dates": [
                {
                    "id": "1",
                    "isResult": False,
                    "datetime": "2025-08-15 19:00:00",
                    "h": {"id": "10", "title": "Home", "short_title": "HOM"},
                    "a": {"id": "20", "title": "Away", "short_title": "AWY"},
                    "goals": {"h": None, "a": None},
                    "xG": {"h": "0.0", "a": "0.00"},
                }
            ]
        },
        scope,
    )
    assert bool(sched.iloc[0]["has_data"]) is False

    # Whitespace around datetime/date still joins team_match_stats.
    tm = parsers.parse_team_match_stats(
        {
            "dates": [
                {
                    "id": "1",
                    "isResult": True,
                    "datetime": " 2025-08-15 19:00:00 ",
                    "h": {"id": "10", "title": "Home", "short_title": "HOM"},
                    "a": {"id": "20", "title": "Away", "short_title": "AWY"},
                }
            ],
            "teams": {
                "10": {
                    "id": "10",
                    "title": "Home",
                    "history": [
                        {
                            "date": " 2025-08-15 19:00:00 ",
                            "h_a": "h",
                            "pts": 3,
                            "xpts": 1.8,
                            "scored": 2,
                            "xG": 1.5,
                            "npxG": 1.5,
                            "npxGD": 1.0,
                            "ppda": {"att": 200, "def": 20},
                            "ppda_allowed": {"att": 180, "def": 18},
                            "deep": 5,
                            "deep_allowed": 2,
                        }
                    ],
                }
            },
        },
        scope,
    )
    assert len(tm) == 1 and tm.iloc[0]["home_points"] == 3

    # None datetime in getTeamData fails closed as UnderstatSchemaDrift.
    with pytest.raises(UnderstatSchemaDrift):
        parsers.validate_team_payload(
            {
                "dates": [
                    {
                        "id": "1",
                        "isResult": True,
                        "datetime": None,
                        "h": {"id": "10", "title": "Home", "short_title": "HOM"},
                        "a": {"id": "20", "title": "Away", "short_title": "AWY"},
                        "goals": {"h": "1", "a": "0"},
                        "xG": {"h": "1.1", "a": "0.4"},
                        "forecast": {"w": "0.6", "d": "0.25", "l": "0.15"},
                        "side": "h",
                        "result": "w",
                    }
                ],
                "players": [],
                "statistics": {},
            },
            source_season_id=2025,
        )


def test_scrape_scope_records_schema_drift_on_null_match_id(tmp_path):
    bad_league = {
        "dates": [
            {
                "id": None,
                "isResult": True,
                "datetime": "2025-08-15 19:00:00",
                "h": {"id": "10", "title": "Home", "short_title": "HOM"},
                "a": {"id": "20", "title": "Away", "short_title": "AWY"},
                "goals": {"h": "1", "a": "0"},
                "xG": {"h": "1.0", "a": "0.5"},
                "forecast": {"w": "0.5", "d": "0.3", "l": "0.2"},
            }
        ],
        "players": [],
        "teams": {},
    }
    client = SimpleNamespace(
        cache_dir=tmp_path,
        get_league_data=lambda *_a, **_kw: bad_league,
    )
    src = UnderstatSource(client, today=date(2025, 8, 20))
    with pytest.raises(UnderstatSchemaDrift):
        src.scrape_scope("ENG-Premier League", "2526", 2025, force_refresh=True)
    assert list((tmp_path / "schema_drift").glob("*league_EPL_2025.json"))


# ---------------------------------------------------------------------------
# W2A-9: Planner UTC boundary, scope_environment year check & operator JSON
# ---------------------------------------------------------------------------


def test_planner_utc_boundary_scope_env_and_operator_guards(_airflow_stubs, monkeypatch):
    from airflow.exceptions import AirflowFailException
    import dag_ingest_understat as dag_mod
    import utils.understat_tasks as ut

    # 2026-09-28 01:00+03:00 is Sunday 2026-09-27 22:00 UTC (NOT Monday!)
    sunday_msk = datetime(2026, 9, 28, 1, 0, tzinfo=timezone(timedelta(hours=3)))
    seen_todays: list[date] = []

    class _Cat:
        def __init__(self, _client, *, today):
            seen_todays.append(today)

        def rolling_scopes(self, **_kw):
            return [
                catalog.UnderstatScope(item.league, item.source_league, item.source_league_id, "2425", 2024, True)
                for item in catalog.LEAGUES
            ] + [
                catalog.UnderstatScope(item.league, item.source_league, item.source_league_id, "2627", 2026, False)
                for item in catalog.LEAGUES
            ]

    monkeypatch.setattr("scrapers.understat.UnderstatClient", lambda **_kw: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr("scrapers.understat.UnderstatCatalog", _Cat)
    plan = dag_mod.plan_current_scopes(logical_date=sunday_msk, run_id=0)
    assert seen_todays == [date(2026, 9, 27)]
    assert all(item["UNDERSTAT_MODE"] == "current" for item in plan)
    assert all(item["UNDERSTAT_RUN_ID"] == "0" for item in plan)

    # scope_environment rejects 1925 for slug '2526' and non-canonical strings.
    for bad_id in (1925, "20_25", "+2025", True):
        with pytest.raises(AirflowFailException):
            ut.scope_environment(
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "source_season_id": bad_id,
                    "discovered": True,
                },
                mode="current",
                run_id="r1",
            )

    # UnderstatScopeOperator rejects NaN JSON output cleanly as AirflowFailException.
    op = ut.UnderstatScopeOperator(task_id="t", bash_command="echo 1", cwd="/opt/airflow")
    op.cwd = "/opt/airflow"
    op.get_env = lambda _ctx: {}
    op.subprocess_hook = SimpleNamespace(
        run_command=lambda **_kw: SimpleNamespace(exit_code=0, output='{"status": NaN}')
    )
    with pytest.raises(AirflowFailException, match="invalid JSON"):
        op.execute({})


# ---------------------------------------------------------------------------
# W2A-10: Diagnostics Infinity/bool guards, forecast validation & _truth_value
# ---------------------------------------------------------------------------


def test_diagnostics_forecast_and_truth_value_guards(monkeypatch):
    # Infinity goals and string 'false' is_result do not raise OverflowError.
    frames = {
        "understat_schedule": pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 1,
                    "is_result": True,
                    "home_team_id": 10,
                    "away_team_id": 20,
                    "home_goals": float("inf"),
                    "away_goals": 0,
                },
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 2,
                    "is_result": "false",
                    "home_team_id": 10,
                    "away_team_id": 20,
                    "home_goals": None,
                    "away_goals": None,
                },
            ]
        ),
        "understat_shots": pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 1,
                    "team_id": 10,
                    "result": "Goal",
                }
            ]
        ),
    }
    signals = anomalies.diagnose_matches(frames)
    assert signals == [{"code": "goal_score_unavailable", "details": {"match": ["ENG-Premier League", "2526", "1"]}}]

    u_sched = pd.DataFrame(
        [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1,
                "date": "2025-08-15 19:00:00",
                "home_team": "Arsenal",
                "away_team": "Chelsea",
                "is_result": True,
                "home_goals": float("inf"),
                "away_goals": 1,
            }
        ]
    )
    f_sched = pd.DataFrame(
        [
            {
                "competition_id": 47,
                "source_season_key": "2025/2026",
                "match_id": 99,
                "utc_time": "2025-08-15 19:00:00Z",
                "home_team_name": "Arsenal",
                "away_team_name": "Chelsea",
                "finished": True,
                "home_score": 2,
                "away_score": 1,
            }
        ]
    )
    summary = criterion.compare_fotmob(u_sched, f_sched)
    assert "scores_n/a=1" in summary

    assert quality._truth_value(1.0) is None
    assert quality._truth_value(0.0) is None
    assert quality._truth_value(1) is True
    assert quality._truth_value(0) is False

    # save_to_iceberg rejects bool and Infinity in forecast_* columns.
    fake_writer = MagicMock()
    monkeypatch.setattr("scrapers.base.base_scraper.IcebergWriter", lambda: fake_writer)
    scraper = UnderstatScraper(
        leagues=["ENG-Premier League"],
        seasons=["2526"],
        client=UnderstatClient(session=SimpleNamespace(headers={}, close=lambda: None)),
    )
    for bad_val in (True, float("inf")):
        bad_df = pd.DataFrame(
            [
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": 1,
                    "forecast_home_win": bad_val,
                    "forecast_draw": 0.2,
                    "forecast_away_win": 0.2,
                }
            ]
        )
        with pytest.raises(ValueError, match="Invalid numeric value"):
            scraper.save_to_iceberg(bad_df, "understat_schedule", batch_id="b1")


# ---------------------------------------------------------------------------
# R1 regressions: NaN/Infinity HTTP & forensic drift, unwind/post-commit close,
# numpy scalars, float 0.0 fid, ASCII digit bounds, and null dates in record_league
# ---------------------------------------------------------------------------


def test_http_nonfinite_json_is_classified_as_payload_error_and_saved_to_schema_drift(tmp_path):
    from scrapers.understat.client import UnderstatPayloadError, save_schema_drift_payload

    nan_body = '{"dates": [{"xG": {"h": NaN}}]}'
    responses = [
        SimpleNamespace(status_code=200, headers={}, text="{}", json=lambda: {}, close=lambda: None),
        SimpleNamespace(
            status_code=200,
            headers={},
            text=nan_body,
            json=lambda: json.loads(nan_body),
            close=lambda: None,
        ),
    ]
    client = UnderstatClient(
        session=SimpleNamespace(headers={}, get=lambda *_a, **_kw: responses.pop(0)),
        cache_dir=tmp_path / "live_nan",
        sleep=lambda _s: None,
        monotonic=lambda: 0.0,
    )
    with pytest.raises(UnderstatPayloadError, match="Non-finite JSON"):
        client.get_league_data("EPL", 2025, force_refresh=True)
    saved_files = list((tmp_path / "live_nan" / "schema_drift").glob("*_league_EPL_2025.json"))
    assert len(saved_files) == 1
    assert saved_files[0].read_text(encoding="utf-8") == nan_body

    # Forensic drift saver preserves dicts containing non-finite floats.
    saved_dict = save_schema_drift_payload(
        tmp_path / "dict_nan", "stat.json", {"stat": [{"hxg": float("nan"), "axg": float("inf")}]}
    )
    assert saved_dict is not None and saved_dict.exists()


def test_context_exit_and_run_scope_close_never_mask_verdicts_or_leak_sessions(monkeypatch):
    import dags.scripts.run_understat_scraper as runner

    # 1. Context-manager __exit__ preserves body exception when close() raises.
    bad_session = SimpleNamespace(headers={}, close=Mock(side_effect=RuntimeError("session close boom")))
    with pytest.raises(ValueError, match="body boom"):
        with UnderstatClient(session=bad_session):
            raise ValueError("body boom")

    bad_mgr = SimpleNamespace(close=Mock(side_effect=RuntimeError("mgr close boom")))
    bad_writer = SimpleNamespace(_get_trino_manager=lambda: bad_mgr, _trino_manager=bad_mgr)
    monkeypatch.setattr("scrapers.base.iceberg_writer.IcebergWriter", lambda **_kw: bad_writer)
    with pytest.raises(ValueError, match="repo body boom"):
        with UnderstatManifestRepository.from_env() as repo:
            repo._get_query()
            raise ValueError("repo body boom")

    monkeypatch.setattr("scrapers.base.base_scraper.IcebergWriter", lambda: SimpleNamespace(_trino_manager=bad_mgr))
    with pytest.raises(ValueError, match="scraper body boom"):
        with UnderstatScraper(
            leagues=["ENG-Premier League"],
            seasons=["2526"],
            client=UnderstatClient(session=SimpleNamespace(headers={}, close=lambda: None)),
        ):
            raise ValueError("scraper body boom")

    # 2. Owned requests.Session is closed on partial UnderstatClient.__init__ failure.
    allocated_session = SimpleNamespace(headers=SimpleNamespace(update=Mock(side_effect=RuntimeError("hdr boom"))), close=Mock())
    monkeypatch.setattr("requests.Session", lambda: allocated_session)
    with pytest.raises(RuntimeError, match="hdr boom"):
        UnderstatClient()
    allocated_session.close.assert_called_once_with()

    # 3. run_scope post-commit repository.close() failure never discards outcome or double-journals.
    owned_repo = SimpleNamespace(close=Mock(side_effect=RuntimeError("post-commit close boom")))
    early_journal = Mock()
    monkeypatch.setattr(
        "scrapers.understat.manifest.UnderstatManifestRepository.from_env",
        lambda: owned_repo,
    )
    monkeypatch.setattr(
        runner,
        "_run_scope_body",
        lambda *_a, **_kw: ({"status": "complete", "errors": []}, 0),
    )
    monkeypatch.setattr(runner, "_journal_early_failure", early_journal)
    rc = runner.main(
        [
            "--mode",
            "current",
            "--league",
            "ENG-Premier League",
            "--season-slug",
            "2526",
            "--source-season-id",
            "2025",
            "--source-discovered",
            "true",
            "--output",
            "-",
        ]
    )
    assert rc == 0
    owned_repo.close.assert_called_once_with()
    early_journal.assert_not_called()


def test_numpy_scalars_float_zero_fid_ascii_digits_and_null_dates(tmp_path, monkeypatch, _airflow_stubs):
    from airflow.exceptions import AirflowFailException
    import dags.dag_ingest_understat as dag_ingest
    import dags.utils.understat_tasks as understat_tasks

    # numpy.bool_ & numpy.int64 across quality, anomalies, criterion, and save_to_iceberg.
    assert quality._truth_value(np.bool_(True)) is True
    assert quality._truth_value(np.bool_(False)) is False
    assert quality._truth_value(np.int64(1)) is True
    assert quality._truth_value(np.int64(0)) is False
    assert anomalies._is_truthy_flag(np.bool_(True)) is True
    assert anomalies._is_truthy_flag(np.bool_(False)) is False
    assert anomalies._is_truthy_flag(np.int64(1)) is True
    assert anomalies._finite_goal_int(np.bool_(True)) is None
    assert anomalies._finite_goal_int(np.int64(2)) == 2

    fake_writer = MagicMock()
    monkeypatch.setattr("scrapers.base.base_scraper.IcebergWriter", lambda: fake_writer)
    scraper = UnderstatScraper(
        leagues=["ENG-Premier League"],
        seasons=["2526"],
        client=UnderstatClient(session=SimpleNamespace(headers={}, close=lambda: None)),
    )
    np_bool_df = pd.DataFrame(
        {
            "league": ["ENG-Premier League", "ENG-Premier League"],
            "season": ["2526", "2526"],
            "game_id": [1, 2],
            "forecast_home_win": pd.Series([np.bool_(True), None], dtype=object),
            "forecast_draw": [0.2, 0.2],
            "forecast_away_win": [0.2, 0.2],
        }
    )
    with pytest.raises(ValueError, match="Invalid numeric value"):
        scraper.save_to_iceberg(np_bool_df, "understat_schedule", batch_id="b1")

    # Float 0.0 fid is rejected in parse_match_html while int 0 stays None.
    players = pd.DataFrame([{"team_id": 10, "player_id": 501, "side": "h"}])
    row = {"game_id": 100, "home_team_id": 10, "away_team_id": 20}
    float_fid_html = (
        "<script>var match_info = JSON.parse('{\"id\":\"100\",\"h\":\"10\",\"a\":\"20\",\"fid\":0.0}');</script>"
        "<div class='timeline-block'></div>"
    )
    with pytest.raises(UnderstatSchemaDrift):
        match_html.parse_match_html(float_fid_html, row, players)

    # Fullwidth Unicode digits are rejected across season/integer boundaries.
    with pytest.raises(AirflowFailException):
        understat_tasks.scope_environment(
            {"league": "ENG-Premier League", "season": "2526", "source_season_id": "２０２５", "discovered": True},
            mode="current",
            run_id="r1",
        )
    with pytest.raises(ValueError):
        catalog.source_season_id_from_slug("２５２６")
    with pytest.raises(ValueError):
        manifest._strict_int("２０２５", "row_count")
    with pytest.raises(UnderstatSchemaDrift):
        parsers._integer("２０２５")

    # Whitespace-only run_id normalizes to 'manual' in plan_current_scopes.
    monkeypatch.setattr(dag_ingest, "UNDERSTAT_LEAGUES", list(catalog.PRODUCTION_LEAGUES), raising=False)
    monkeypatch.setattr(
        "scrapers.understat.UnderstatClient",
        lambda **_kw: SimpleNamespace(cache_dir=tmp_path, close=lambda: None),
    )
    monkeypatch.setattr(
        "scrapers.understat.UnderstatCatalog.rolling_scopes",
        lambda *_a, **_kw: [
            catalog.UnderstatScope(
                league="ENG-Premier League",
                season="2526",
                source_league="EPL",
                source_league_id=1,
                source_season_id=2025,
                discovered=True,
                is_closed=False,
            )
        ],
    )
    planned = dag_ingest.plan_current_scopes(
        run_id="   ",
        data_interval_end=datetime(2026, 8, 18, 9, 0, tzinfo=timezone.utc),
    )
    assert planned[0]["UNDERSTAT_RUN_ID"] == "manual"

    # record_league ignores None/empty datetime on unplayed fixtures.
    cat = UnderstatCatalog(SimpleNamespace(cache_dir=tmp_path), today=date(2026, 9, 1))
    recorded = cat.record_league(
        catalog.LEAGUE_BY_CANONICAL["ENG-Premier League"],
        2026,
        {
            "dates": [
                {"id": "1", "isResult": True, "datetime": "2026-08-15 19:00:00"},
                {"id": "2", "isResult": False, "datetime": None},
            ],
            "players": [],
            "teams": {},
        },
    )
    assert recorded["last_match"] == "2026-08-15"
    assert recorded["months"] == ["2026-08"]
    assert recorded["schedule_closed"] is False
