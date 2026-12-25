"""Offline unit & DuckDB parity tests for ``dags/utils/transfermarkt_silver_tasks.py`` (#2851)."""

from __future__ import annotations

import ast
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import sqlglot
import yaml

import utils.silver_core_runner as runner
import utils.transfermarkt_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = (
    REPO_ROOT / "configs" / "medallion" / "transfermarkt_silver" / "core_schema.yaml"
)
SQL_TEST_DIR = REPO_ROOT / "tests" / "unit" / "sql"
if str(SQL_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(SQL_TEST_DIR))

import _transfermarkt_silver_sql as tm_sql  # noqa: E402


class _FakeCursor:
    def __init__(self, responses=None, *, hook=None):
        self._responses = list(responses or [])
        self._hook = hook
        self.executed: list[str] = []
        self._pending = None

    def execute(self, sql: str):
        self.executed.append(sql)
        if self._hook is not None:
            out = self._hook(sql, self.executed)
            if out is not None:
                self._pending = out
                return
        self._pending = self._responses.pop(0) if self._responses else []

    def fetchall(self):
        res, self._pending = self._pending, None
        return res

    def fetchone(self):
        rows = self.fetchall()
        return rows[0] if rows else None


class _FakeCtx:
    def __init__(self, cur):
        self._cur = cur

    def __enter__(self):
        return self._cur

    def __exit__(self, *args):
        return False


def _to_duckdb(trino_sql: str) -> str:
    ast_node = sqlglot.parse_one(trino_sql, read="trino").transform(
        tm_sql._adapt_trino_ast_for_duckdb
    )
    sql = ast_node.sql(dialect="duckdb")
    return sql.replace("iceberg.bronze.", "bronze.").replace("iceberg.silver.", "silver.")


def _rich_bronze_fixtures() -> dict[str, list[dict]]:
    t0, t1, t2, t3 = tm_sql.T0, tm_sql.T1, tm_sql.T2, tm_sql.T3
    return {
        "transfermarkt_competitions": [
            tm_sql.stamp_registry({"competition_id": "GB1", "slug": "premier-league", "name": "Premier League", "classification_status": "eligible"}, discovered_at=t0, ingested_at=t0),
            tm_sql.stamp_registry({"competition_id": "ofb", "slug": "oefb-cup", "name": "OFB Cup", "classification_status": "eligible"}, discovered_at=t0, ingested_at=t0),
            tm_sql.stamp_registry({"competition_id": "ofb", "slug": "oefb-cup", "name": "OFB Cup Newer", "classification_status": "eligible"}, discovered_at=t1, ingested_at=t1, batch_id="b-2"),
            tm_sql.stamp_registry({"competition_id": " ", "name": "Blank"}, discovered_at=t0, ingested_at=t0),
        ],
        "transfermarkt_competition_editions": [
            tm_sql.stamp_registry({"competition_id": "GB1", "edition_id": "2024", "canonical_season": "2425", "season_format": "split_year", "current": False}, discovered_at=t0, ingested_at=t0),
            tm_sql.stamp_registry({"competition_id": "GB1", "edition_id": "2025", "canonical_season": "2526", "season_format": "split_year", "current": True}, discovered_at=t1, ingested_at=t1),
            tm_sql.stamp_registry({"competition_id": "ofb", "edition_id": "2025", "canonical_season": "2526", "season_format": "split_year", "current": True}, discovered_at=t1, ingested_at=t1),
            tm_sql.stamp_registry({"competition_id": "WC", "edition_id": "2026", "canonical_season": "2026", "season_format": "single_year", "current": True}, discovered_at=t1, ingested_at=t1),
        ],
        "transfermarkt_club_profile_observations": [
            tm_sql.stamp_obs({"club_id": "11", "name": "Arsenal FC", "short_name": "Arsenal", "country_id": "189", "is_national_team": False}, observed_at=t1),
            tm_sql.stamp_obs({"club_id": "bad", "name": "Bad ID"}, observed_at=t1),
        ],
        "transfermarkt_squad_memberships": [
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "11", "club_name": "Arsenal FC", "player_id": "100", "player_name": "Player One", "shirt_number": 7}, observed_at=t0),
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "11", "club_name": "Arsenal FC", "player_id": "100", "player_name": "Player One Updated", "shirt_number": 10}, observed_at=t1, batch_id="b-2"),
            tm_sql.stamp_obs({"league": "ofb", "season": "2526", "club_id": "22", "club_name": "Rapid Wien", "player_id": "200", "player_name": "Player Two", "shirt_number": 9}, observed_at=t1),
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "notnum", "player_id": "300", "player_name": "Skipped"}, observed_at=t1),
        ],
        "transfermarkt_player_attribute_observations": [
            # Player 100 in 2425 (older edition): state A -> A -> B -> A (return preserved!)
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "player_name": "Player One", "market_value_eur": 1000}, observed_at=t0),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "player_name": "Player One", "market_value_eur": 1000}, observed_at=t1),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "player_name": "Player One", "market_value_eur": 2000}, observed_at=t2),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "player_name": "Player One", "market_value_eur": 1000}, observed_at=t3),
            # Player 100 in 2526 (newer edition)
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "11", "player_id": "100", "player_name": "Player One", "market_value_eur": 5000}, observed_at=t2),
            # Non-numeric player_id skipped
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "11", "player_id": "bad", "player_name": "Skip"}, observed_at=t2),
        ],
        "transfermarkt_player_contract_observations": [
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "contract_until": date(2027, 6, 30), "contract_status": "ok"}, observed_at=t0, observation_status="observed_present"),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "contract_until": date(2027, 6, 30), "contract_status": "ok"}, observed_at=t1, observation_status="observed_present"),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "contract_until": date(2028, 6, 30), "contract_status": "ok"}, observed_at=t2, observation_status="not_applicable"),
            tm_sql.stamp_obs({"league": "GB1", "season": "2425", "club_id": "11", "player_id": "100", "contract_until": date(2027, 6, 30), "contract_status": "ok"}, observed_at=t3, observation_status="observed_present"),
            tm_sql.stamp_obs({"league": "GB1", "season": "2526", "club_id": "11", "player_id": "100", "contract_until": date(2029, 6, 30), "contract_status": "ok"}, observed_at=t2, observation_status="observed_present"),
        ],
        "transfermarkt_market_value_points": [
            tm_sql.stamp_obs({"player_id": "100", "mv_date": date(2025, 1, 1), "value_eur": 5000000, "is_value_removed": False, "mv_raw": "€5.00m", "club_id": "11"}, observed_at=t1),
            tm_sql.stamp_obs({"player_id": "100", "mv_date": date(2025, 6, 1), "value_eur": None, "is_value_removed": True, "mv_raw": "-", "club_id": "11"}, observed_at=t2),
            tm_sql.stamp_obs({"player_id": "bad", "mv_date": date(2025, 6, 1), "value_eur": 100, "is_value_removed": False}, observed_at=t2),
        ],
        "transfermarkt_transfer_events": [
            tm_sql.stamp_obs({"transfer_id": "a" * 64, "player_id": "100", "from_club_id": "11", "to_club_id": "33", "to_club_name": "Club 33", "fee_text": "€10.00m", "fee_eur": 10000000, "is_loan_end": False, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "b" * 64, "player_id": "100", "from_club_id": "33", "to_club_id": "44", "fee_text": "free transfer", "fee_eur": None, "is_loan_end": False, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "c" * 64, "player_id": "100", "from_club_id": "44", "to_club_id": "11", "fee_text": "loan transfer", "fee_eur": None, "is_loan_end": False, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "d" * 64, "player_id": "100", "from_club_id": "11", "to_club_id": "44", "fee_text": "End of loan", "fee_eur": None, "is_loan_end": True, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "e" * 64, "player_id": "100", "from_club_id": "44", "to_club_id": "11", "fee_text": "undisclosed", "fee_eur": None, "is_loan_end": False, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "f" * 64, "player_id": "100", "from_club_id": "11", "to_club_id": "33", "fee_text": "?", "fee_eur": None, "is_loan_end": False, "is_upcoming": False}, observed_at=t1),
            tm_sql.stamp_obs({"transfer_id": "0" * 64, "player_id": "100", "from_club_id": "33", "to_club_id": "11", "fee_text": "Draft pick", "fee_eur": None, "is_loan_end": False, "is_upcoming": True}, observed_at=t1),
        ],
        "transfermarkt_coach_stints": [
            tm_sql.stamp_obs({"stint_id": "s1", "coach_id": "500", "club_id": "55", "name": "Coach A", "role": "Manager"}, observed_at=t1),
            tm_sql.stamp_obs({"stint_id": "s1", "coach_id": "500", "club_id": "55", "name": "Coach A v2", "role": "Manager"}, observed_at=t2, batch_id="b-2"),
            tm_sql.stamp_obs({"stint_id": "s2", "coach_id": "notnum", "club_id": "55"}, observed_at=t2),
        ],
        "transfermarkt_player_injury_history_observations": [
            tm_sql.stamp_obs({"player_id": "100", "episode_key": "ep1", "injury": "Hamstring"}, observed_at=t0),
            tm_sql.stamp_obs({"player_id": "100", "episode_key": "ep1", "injury": "Hamstring rev"}, observed_at=t1),
        ],
        "transfermarkt_player_absence_history_observations": [
            tm_sql.stamp_obs({"player_id": "100", "absence_identity": "ab1", "club_id": "11", "competition_id": "ofb", "absence_kind": "suspension"}, observed_at=t0),
            tm_sql.stamp_obs({"player_id": "100", "absence_identity": "ab1", "club_id": "11", "competition_id": "OFB", "absence_kind": "suspension"}, observed_at=t1),
        ],
        "transfermarkt_achievement_observations": [
            tm_sql.stamp_obs({"recipient_type": "player", "recipient_id": "100", "award_id": "a1", "trophy_id": "t1", "season_id": "2024", "title": "Winner", "result": "1", "club_id": "11", "competition_id": "ofb", "source_capture_id": "cap-1"}, observed_at=t0),
            tm_sql.stamp_obs({"recipient_type": "player", "recipient_id": "100", "award_id": "a1", "trophy_id": "t1", "season_id": "2024", "title": "Winner", "result": "1", "club_id": "11", "competition_id": "OFB", "source_capture_id": "cap-2"}, observed_at=t1),
        ],
        "transfermarkt_national_career_aggregate_observations": [
            tm_sql.stamp_obs({"player_id": "100", "national_team_id": "3262", "period": "total", "metric": "appearances", "metric_value": 12.0}, observed_at=t1),
            tm_sql.stamp_obs({"player_id": "100", "national_team_id": "3262", "period": "total", "metric": "goals", "metric_value": 0.0}, observed_at=t1),
            tm_sql.stamp_obs({"player_id": "100", "national_team_id": "3262", "period": "total", "metric": "ignored_metric", "metric_value": 99.0}, observed_at=t1),
        ],
        "transfermarkt_player_representation_observations": [
            tm_sql.stamp_obs({"player_id": "100", "relation_type": "agency", "representative_key": "ag1", "representative_id": "900", "source_capture_id": "cap-1"}, observed_at=t1),
            tm_sql.stamp_obs({"player_id": "100", "relation_type": "agency", "representative_key": "ag1", "representative_id": "900", "source_capture_id": "cap-2"}, observed_at=t1, batch_id="b-2"),
        ],
        "transfermarkt_club_staff_observations": [
            # LAG A -> A -> B -> A return preserved!
            tm_sql.stamp_obs({"club_id": "11", "person_id": "700", "section": "Coaching Staff", "role": "Assistant", "name": "Staff A", "appointed_date": None}, observed_at=t0),
            tm_sql.stamp_obs({"club_id": "11", "person_id": "700", "section": "Coaching Staff", "role": "Assistant", "name": "Staff A", "appointed_date": None}, observed_at=t1),
            tm_sql.stamp_obs({"club_id": "11", "person_id": "700", "section": "Coaching Staff", "role": "Assistant", "name": "Staff B", "appointed_date": date(2025, 1, 1)}, observed_at=t2),
            tm_sql.stamp_obs({"club_id": "11", "person_id": "700", "section": "Coaching Staff", "role": "Assistant", "name": "Staff A", "appointed_date": None}, observed_at=t3),
        ],
        "transfermarkt_referee_aggregate_observations": [
            tm_sql.stamp_obs({"referee_id": "800", "competition_id": "ofb", "edition_id": "2025", "metric": "yellow_cards", "value": "5", "raw_value": "5"}, observed_at=t1),
            tm_sql.stamp_obs({"referee_id": "800", "competition_id": "OFB", "edition_id": "2025", "metric": "direct_red_cards", "value": None, "raw_value": "-"}, observed_at=t1, observation_status="explicit_none", status_reason="referees:dash"),
        ],
    }


def _populate_duckdb_with_bronze_and_silver(con: duckdb.DuckDBPyConnection, fixtures: dict[str, list[dict]]) -> None:
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE SCHEMA bronze")
    con.execute("CREATE SCHEMA silver")

    for b_name, rows in fixtures.items():
        cols = tm_sql.BRONZE_SCHEMAS[b_name]
        ddl = ", ".join(f'"{c}" {tm_sql.BRONZE_DDL_TYPES[t]}' for c, t in cols.items())
        con.execute(f"CREATE TABLE bronze.{b_name} ({ddl})")
        if rows:
            col_names = list(cols.keys())
            marks = ", ".join("?" for _ in col_names)
            col_sql = ", ".join(f'"{c}"' for c in col_names)
            payload = [[r.get(c) for c in col_names] for r in rows]
            con.executemany(f"INSERT INTO bronze.{b_name} ({col_sql}) VALUES ({marks})", payload)

    for table_meta in mod.TRANSFERMARKT_SILVER_TABLES:
        raw_sql = tm_sql.read_transfermarkt_sql(table_meta.table_name)
        duck_select = _to_duckdb(raw_sql)
        con.execute(
            f"CREATE TABLE silver.{table_meta.table_name} AS "
            f"SELECT *, CURRENT_TIMESTAMP AS _silver_created_at FROM ({duck_select}) src"
        )


class TestCoreSchemaAndIsolation:
    def test_table_specs_match_core_schema_yaml_1_to_1(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared = schema["tables"]

        assert [t.table_name for t in mod.TRANSFERMARKT_SILVER_TABLES] == list(declared.keys())
        assert len(mod.TRANSFERMARKT_SILVER_TABLES) == 16
        assert list(mod.ALLOWED_OBSERVATION_STATUSES) == schema["enums"]["observation_status"]

        for t in mod.TRANSFERMARKT_SILVER_TABLES:
            cfg = declared[t.table_name]
            assert t.scope == cfg["scope"] == "global"
            assert t.partition_columns == tuple(cfg["partitioning"]) == ()
            assert t.natural_key == tuple(cfg["natural_key"])
            assert t.bronze_sources == tuple(cfg["sources"])
            assert t.pit_quality == cfg["pit_quality"]
            assert (REPO_ROOT / t.sql_file).is_file(), t.sql_file

        # Verify OBSERVATION_STATUS_COLUMNS and COMPETITION_ID_COLUMNS match schema 1:1
        expected_obs = [
            (name, col["name"])
            for name, cfg in declared.items()
            for col in cfg["columns"]
            if "observation_status" in col["name"]
        ]
        assert list(mod.OBSERVATION_STATUS_COLUMNS) == expected_obs
        assert len(mod.OBSERVATION_STATUS_COLUMNS) == 15

        expected_comp = [
            (name, col["name"])
            for name, cfg in declared.items()
            for col in cfg["columns"]
            if col["name"] in ("competition_id", "latest_competition_id")
        ]
        assert list(mod.COMPETITION_ID_COLUMNS) == expected_comp
        assert len(mod.COMPETITION_ID_COLUMNS) == 8

    def test_no_airflow_trino_scrapers_or_legacy_silver_imports(self):
        source = Path(mod.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)

        top_imports: list[str] = []
        for node in tree.body:
            if isinstance(node, ast.Import):
                top_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                top_imports.append(node.module)
        for name in top_imports:
            assert not name.startswith("airflow")
            assert not name.startswith("trino")
            assert not name.startswith("scrapers")

        all_imports: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                all_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                all_imports.append(node.module)
        for name in all_imports:
            assert name != "utils.silver_tasks"
            assert not name.endswith(".silver_tasks")
            assert "silver_slots" not in name
            assert "silver_reader_barrier" not in name
            assert not name.startswith("scrapers")


class TestAuthAndParams:
    def test_cursor_fails_closed_without_valid_credentials(self, monkeypatch):
        monkeypatch.delenv("TRINO_SRC_TRANSFERMARKT_PASSWORD", raising=False)
        monkeypatch.delenv("TRINO_USER", raising=False)
        monkeypatch.delenv("TRINO_PASSWORD", raising=False)
        with pytest.raises(RuntimeError, match="TRINO_SRC_TRANSFERMARKT_PASSWORD"):
            with mod.transfermarkt_trino_cursor():
                pass

        # Reject fallback when TRINO_USER is not src_transfermarkt (e.g. airflow)
        monkeypatch.setenv("TRINO_USER", "airflow")
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")
        with pytest.raises(RuntimeError, match="TRINO_SRC_TRANSFERMARKT_PASSWORD"):
            with mod.transfermarkt_trino_cursor():
                pass

    def test_cursor_accepts_dedicated_env_and_rejects_wrong_current_user(self, monkeypatch):
        import trino

        monkeypatch.setenv("TRINO_SRC_TRANSFERMARKT_PASSWORD", "tm-secret")
        captured: dict[str, object] = {}
        closed = []
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                [] if sql.startswith("SET SESSION")
                else [(0,)] if "silver_core_admission_probe" in sql
                else [("src_transfermarkt",)] if sql == "SELECT current_user"
                else [(1,)]
            )
        )

        class FakeConn:
            def cursor(self):
                return raw_cur

            def close(self):
                closed.append(True)

        monkeypatch.setattr(trino.auth, "BasicAuthentication", lambda u, p: ("basic", u, p))
        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: captured.update(kw) or FakeConn())

        with mod.transfermarkt_trino_cursor(
            now=lambda: datetime(2026, 12, 25, 6, 45, tzinfo=timezone.utc)
        ) as cur:
            cur.execute("SELECT 1")
            assert cur.fetchall() == [(1,)]

        assert captured["user"] == "src_transfermarkt"
        assert captured["source"] == "transfermarkt:silver"
        assert captured["session_properties"]["query_max_memory"] == "3GB"
        assert captured["session_properties"]["query_max_total_memory"] == "5GB"
        assert closed == [True]

        # Wrong principal returned by SELECT current_user fails closed
        bad_cur = _FakeCursor(
            hook=lambda sql, _: (
                [] if sql.startswith("SET SESSION")
                else [(0,)] if "silver_core_admission_probe" in sql
                else [("airflow",)] if sql == "SELECT current_user"
                else []
            )
        )

        class BadConn:
            def cursor(self):
                return bad_cur

            def close(self):
                closed.append("bad")

        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: BadConn())
        with pytest.raises(RuntimeError, match="Trino principal mismatch"):
            with mod.transfermarkt_trino_cursor(
                now=lambda: datetime(2026, 12, 25, 6, 45, tzinfo=timezone.utc)
            ):
                pass
        assert "bad" in closed

    def test_cursor_accepts_isolated_contour_env(self, monkeypatch):
        import trino

        monkeypatch.delenv("TRINO_SRC_TRANSFERMARKT_PASSWORD", raising=False)
        monkeypatch.setenv("TRINO_USER", "src_transfermarkt")
        monkeypatch.setenv("TRINO_PASSWORD", "contour-secret")
        captured: dict[str, object] = {}
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                [] if sql.startswith("SET SESSION")
                else [(0,)] if "silver_core_admission_probe" in sql
                else [("src_transfermarkt",)] if sql == "SELECT current_user"
                else [(42,)]
            )
        )

        class FakeConn:
            def cursor(self):
                return raw_cur

            def close(self):
                pass

        monkeypatch.setattr(trino.auth, "BasicAuthentication", lambda u, p: ("basic", u, p))
        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: captured.update(kw) or FakeConn())

        with mod.transfermarkt_trino_cursor(
            now=lambda: datetime(2026, 12, 25, 6, 45, tzinfo=timezone.utc)
        ) as cur:
            cur.execute("SELECT 42")
            assert cur.fetchall() == [(42,)]

        assert captured["user"] == "src_transfermarkt"
        assert captured["auth"] == ("basic", "src_transfermarkt", "contour-secret")
        assert captured["source"] == "transfermarkt:silver"

    def test_param_validators(self):
        assert mod.normalize_bool_param(None, "force_rebuild") is False
        assert mod.normalize_bool_param(True, "force_rebuild") is True
        with pytest.raises(ValueError, match="force_rebuild"):
            mod.normalize_bool_param("yes", "force_rebuild")

        assert mod.normalize_exclude_tables(None) == ()
        assert mod.normalize_exclude_tables([]) == ()
        assert mod.normalize_exclude_tables(
            ["transfermarkt_player_representation", "transfermarkt_player_representation"]
        ) == ("transfermarkt_player_representation",)
        with pytest.raises(ValueError, match="exclude_tables"):
            mod.normalize_exclude_tables("transfermarkt_player_representation")
        with pytest.raises(ValueError, match="Unknown Transfermarkt Silver table"):
            mod.normalize_exclude_tables(["transfermarkt_nonexistent"])
        with pytest.raises(ValueError, match="cannot exclude all 16"):
            mod.normalize_exclude_tables([t.table_name for t in mod.TRANSFERMARKT_SILVER_TABLES])


class TestSignalsAndTransform:
    def test_multisource_signals_react_to_secondary_sources(self):
        meta = mod.TRANSFERMARKT_SILVER_TABLES_BY_NAME["transfermarkt_player_observations"]
        cur1 = _FakeCursor(
            [
                [(100, "2026-12-20 00:00:00", "a1", 2)],
                [(100, "2026-12-20 00:00:00", "c1", 2)],
                [(50, "2026-12-20 00:00:00", "e1", 1)],
            ]
        )
        sig1 = mod.fetch_unpartitioned_signal(cur1, meta)

        # Change only secondary source (contract_observations)
        cur2 = _FakeCursor(
            [
                [(100, "2026-12-20 00:00:00", "a1", 2)],
                [(101, "2026-12-25 01:00:00", "c2", 3)],
                [(50, "2026-12-20 00:00:00", "e1", 1)],
            ]
        )
        sig2 = mod.fetch_unpartitioned_signal(cur2, meta)
        assert sig1 != sig2
        assert sig2[1] == 100  # primary count preserved

    def test_run_transform_rebuilt_skipped_and_excluded(self, monkeypatch):
        # Excluded skips Trino completely
        monkeypatch.setattr(
            mod, "transfermarkt_trino_cursor",
            lambda **kw: (_ for _ in ()).throw(AssertionError("should not connect")),
        )
        excluded_res = mod.run_transfermarkt_silver_transform(
            "transfermarkt_player_representation",
            params={"exclude_tables": ["transfermarkt_player_representation"]},
            dag_run=SimpleNamespace(run_id="pilot__15"),
        )
        assert excluded_res["status"] == "excluded"
        assert excluded_res["rebuilt_units"] == 0

        # Active table calls build_unpartitioned_table
        fake_cur = _FakeCursor([[], []])
        captured: dict[str, object] = {}
        monkeypatch.setattr(mod, "transfermarkt_trino_cursor", lambda **kw: _FakeCtx(fake_cur))
        monkeypatch.setattr(mod, "fetch_unpartitioned_signal", lambda cur, meta: ("hash-1", 10))
        monkeypatch.setattr(
            runner,
            "build_unpartitioned_table",
            lambda cur, cfg, spec, **kw: captured.update({"cfg": cfg, "spec": spec, "kw": kw}) or 1,
        )
        rebuilt_res = mod.run_transfermarkt_silver_transform(
            "transfermarkt_competitions",
            params={"force_rebuild": True},
            dag_run=SimpleNamespace(run_id="pilot__16"),
        )
        assert rebuilt_res["status"] == "rebuilt"
        assert rebuilt_res["rebuilt_units"] == 1
        assert captured["kw"]["force_rebuild"] is True
        assert captured["kw"]["current_signal"] == ("hash-1", 10)
        assert captured["cfg"].build_state_table == mod.BUILD_STATE_TABLE

        monkeypatch.setattr(runner, "build_unpartitioned_table", lambda *a, **kw: 0)
        skipped_res = mod.run_transfermarkt_silver_transform(
            "transfermarkt_competitions",
            params={},
            dag_run=SimpleNamespace(run_id="pilot__noop"),
        )
        assert skipped_res["status"] == "skipped_unchanged"


class TestDuckDBEndToEndReconciliation:
    def test_all_16_tables_reconcile_end_to_end_in_duckdb(self, monkeypatch):
        con = duckdb.connect(":memory:")
        try:
            _populate_duckdb_with_bronze_and_silver(con, _rich_bronze_fixtures())

            class DuckCursor:
                def __init__(self):
                    self._rows = []

                def execute(self, sql: str):
                    res = con.execute(_to_duckdb(sql))
                    self._rows = res.fetchall()

                def fetchall(self):
                    return self._rows

            duck_cur = DuckCursor()
            monkeypatch.setattr(mod, "transfermarkt_trino_cursor", lambda **kw: _FakeCtx(duck_cur))

            result = mod.reconcile_transfermarkt_silver_with_bronze(params={})
            assert result["status"] == "success"
            assert len(result["tables"]) == 16
            for tbl_name, stats in result["tables"].items():
                assert stats["silver_rows"] > 0, tbl_name
                assert stats["silver_rows"] == stats["expected_bronze_rows"], (tbl_name, stats)
                assert stats["distinct_pk_rows"] == stats["silver_rows"], (tbl_name, stats)
                assert stats["null_pk_rows"] == 0, (tbl_name, stats)
                assert stats["null_created_at_rows"] == 0, (tbl_name, stats)

            # LAG A->A->B->A preserved 3 state rows out of 4 obs (plus 1 row in 2526)
            po_lag = result["audit_counters"]["lag_compression"]["transfermarkt_player_observations"]
            assert po_lag == {
                "silver_states": 4,
                "sum_observation_count": 5,
                "expected_bronze_obs": 5,
                "invalid_interval_rows": 0,
            }
            staff_lag = result["audit_counters"]["lag_compression"]["transfermarkt_club_staff"]
            assert staff_lag == {
                "silver_states": 3,
                "sum_observation_count": 4,
                "expected_bronze_obs": 4,
                "invalid_interval_rows": 0,
            }

            assert result["audit_counters"]["competition_id_collisions"] == {
                "transfermarkt_competitions": 0,
                "transfermarkt_competition_editions": 0,
            }
            assert all(v == 0 for v in result["audit_counters"]["competition_id_bad_case"].values())

            assert result["audit_counters"]["market_value_invariants"] == {
                "null_flag_rows": 0,
                "removed_with_value_rows": 0,
                "active_without_value_rows": 0,
                "removed_total_rows": 1,
                "active_total_rows": 1,
            }
            fee_bd = result["audit_counters"]["transfer_fee_kind_breakdown"]
            assert set(fee_bd) == set(mod.ALLOWED_FEE_KINDS)
            assert fee_bd["free"]["zero_fee_rows"] == 1
            for kind, stats in fee_bd.items():
                if kind != "free":
                    assert stats["zero_fee_rows"] == 0, (kind, stats)
            assert result["audit_counters"]["unknown_observation_statuses"] == []
        finally:
            con.close()


class TestReconciliationNegativeCases:
    def _build_happy_duck_hook(self, con: duckdb.DuckDBPyConnection):
        def _execute(sql: str):
            return con.execute(_to_duckdb(sql)).fetchall()

        return _execute

    @pytest.mark.parametrize(
        "mutation_sql,expected_error",
        [
            (
                "INSERT INTO silver.transfermarkt_competitions SELECT * FROM silver.transfermarkt_competitions LIMIT 1",
                "duplicate natural keys",
            ),
            (
                "UPDATE silver.transfermarkt_competitions SET _silver_created_at = NULL",
                "NULL _silver_created_at",
            ),
            (
                "DELETE FROM silver.transfermarkt_competitions",
                "silver has 0 rows",
            ),
            (
                "UPDATE silver.transfermarkt_market_value_points SET value_eur = 123 WHERE is_value_removed = TRUE",
                "is_value_removed=true => value_eur IS NULL",
            ),
            (
                "UPDATE silver.transfermarkt_market_value_points SET value_eur = NULL WHERE is_value_removed = FALSE",
                "is_value_removed=false => value_eur IS NOT NULL",
            ),
            (
                "UPDATE silver.transfermarkt_transfer_events SET fee_eur = 0 WHERE fee_kind = 'loan'",
                "only 'free' may have fee_eur=0",
            ),
            (
                "UPDATE silver.transfermarkt_transfer_events SET fee_eur = 999 WHERE fee_kind = 'undisclosed'",
                "non-null fee_eur for fee_kind='undisclosed'",
            ),
            (
                "UPDATE silver.transfermarkt_transfer_events SET fee_kind = 'mystery'",
                "invalid fee_kind='mystery'",
            ),
            (
                "UPDATE silver.transfermarkt_coach_stints SET observation_status = 'unexpected_banner'",
                "unknown observation_status 'unexpected_banner'",
            ),
            (
                "UPDATE silver.transfermarkt_coach_stints SET observation_status = 'error'",
                "unknown observation_status 'error'",
            ),
            (
                "UPDATE silver.transfermarkt_player_observations SET contract_observation_status = 'weird_state'",
                "contract_observation_status: unknown observation_status 'weird_state'",
            ),
            (
                "UPDATE silver.transfermarkt_achievements SET competition_id = 'ofb' WHERE competition_id = 'OFB'",
                r"not normalized to UPPER\(TRIM\(competition_id\)\)",
            ),
        ],
    )
    def test_dq_failures_raise_actionable_errors(self, monkeypatch, mutation_sql, expected_error):
        con = duckdb.connect(":memory:")
        try:
            _populate_duckdb_with_bronze_and_silver(con, _rich_bronze_fixtures())
            con.execute(mutation_sql)

            class DuckCursor:
                def __init__(self):
                    self._rows = []

                def execute(self, sql: str):
                    self._rows = con.execute(_to_duckdb(sql)).fetchall()

                def fetchall(self):
                    return self._rows

            monkeypatch.setattr(mod, "transfermarkt_trino_cursor", lambda **kw: _FakeCtx(DuckCursor()))
            with pytest.raises(Exception, match=expected_error):
                mod.reconcile_transfermarkt_silver_with_bronze(params={})
        finally:
            con.close()

    def test_bronze_upper_competition_id_collision_fails(self, monkeypatch):
        fixtures = _rich_bronze_fixtures()
        # Add genuine collision: two distinct trimmed IDs with same UPPER() value
        fixtures["transfermarkt_competitions"].append(
            tm_sql.stamp_registry({"competition_id": "gb1", "name": "Collision"}, discovered_at=tm_sql.T2, ingested_at=tm_sql.T2)
        )
        con = duckdb.connect(":memory:")
        try:
            _populate_duckdb_with_bronze_and_silver(con, fixtures)

            class DuckCursor:
                def __init__(self):
                    self._rows = []

                def execute(self, sql: str):
                    self._rows = con.execute(_to_duckdb(sql)).fetchall()

                def fetchall(self):
                    return self._rows

            monkeypatch.setattr(mod, "transfermarkt_trino_cursor", lambda **kw: _FakeCtx(DuckCursor()))
            with pytest.raises(Exception, match="UPPER\\(competition_id\\) collision"):
                mod.reconcile_transfermarkt_silver_with_bronze(params={})
        finally:
            con.close()

    def test_exclude_tables_reconciles_fifteen_without_touching_excluded(self, monkeypatch):
        con = duckdb.connect(":memory:")
        try:
            _populate_duckdb_with_bronze_and_silver(con, _rich_bronze_fixtures())
            con.execute("DROP TABLE silver.transfermarkt_player_representation")

            class DuckCursor:
                def __init__(self):
                    self._rows = []

                def execute(self, sql: str):
                    assert "transfermarkt_player_representation" not in sql
                    self._rows = con.execute(_to_duckdb(sql)).fetchall()

                def fetchall(self):
                    return self._rows

            monkeypatch.setattr(mod, "transfermarkt_trino_cursor", lambda **kw: _FakeCtx(DuckCursor()))
            result = mod.reconcile_transfermarkt_silver_with_bronze(
                params={"exclude_tables": ["transfermarkt_player_representation"]}
            )
            assert result["status"] == "success"
            assert len(result["tables"]) == 15
            assert "transfermarkt_player_representation" not in result["tables"]
        finally:
            con.close()

    def test_concurrent_bronze_append_uses_time_travel_with_ingested_at_fallback(self, monkeypatch):
        executed: list[str] = []

        def _hook(sql: str, log: list[str]):
            executed.append(sql)
            if "MIN(_silver_created_at)" in sql:
                return [("2026-12-25 06:45:00.123456",)]
            if "FOR TIMESTAMP AS OF" in sql:
                raise RuntimeError("No valid snapshot found for timestamp")
            if "_ingested_at <= TIMESTAMP '2026-12-25 06:45:00.123456'" in sql:
                return [(10,)]
            return None

        cur = _FakeCursor(hook=_hook)
        delta = mod._verify_concurrent_bronze_delta(
            cur, "transfermarkt_competitions", silver_count=10, expected_bronze=12
        )
        assert delta == 2
        assert any("FOR TIMESTAMP AS OF TIMESTAMP '2026-12-25 06:45:00.123456 UTC'" in s for s in executed)
        assert any("_ingested_at <= TIMESTAMP '2026-12-25 06:45:00.123456'" in s for s in executed)

    def test_time_travel_success_does_not_fallback(self):
        executed: list[str] = []

        def _hook(sql: str, log: list[str]):
            executed.append(sql)
            if "MIN(_silver_created_at)" in sql:
                return [("2026-12-25 06:45:00",)]
            if "FOR TIMESTAMP AS OF" in sql:
                return [(10,)]
            return None

        cur = _FakeCursor(hook=_hook)
        delta = mod._verify_concurrent_bronze_delta(
            cur, "transfermarkt_competitions", silver_count=10, expected_bronze=13
        )
        assert delta == 3
        assert not any("_ingested_at <=" in s for s in executed)
