import json
import sqlite3
import threading
import time
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from scrapers.fotmob.repository import (
    CURRENT_VIEW_SPECS,
    LEGACY_PARSER_VERSION,
    MANIFEST_TABLE,
    _COMMIT_CONFLICT_RETRIES,
    PARSER_VERSION,
    REPLACE_TARGET_CURRENT_TABLES,
    REPLACE_TARGET_MANIFEST_IDENTITIES,
    FotMobRepository,
    ManifestStatus,
    MemoryFotMobRepository,
    TABLE_PARTITIONS,
    TableRows,
    TargetCommit,
    deterministic_target_batch_id,
    normalize_rows,
)
from scrapers.fotmob.domain import (
    CompetitionScopeEvidence,
    ProbeStatus,
    ScopeDecision,
)


class RecordingWriter:
    def __init__(self):
        self.calls = []

    def write_dataframe(self, df: pd.DataFrame, **kwargs):
        self.calls.append((df.copy(), dict(kwargs)))
        return f"iceberg.{kwargs['database']}.{kwargs['table']}"


@pytest.mark.parametrize("value", [False, True, None, 0, 1.5, "false", "null", "text", {"flag": False}, [None, False]])
def test_1291_json_column_roundtrips_through_physical_write(value):
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer)
    repository.commit(_commit(), [TableRows("fotmob_matches", [{
        "competition_id": "289", "source_season_key": "2017/2019", "source_json": value,
    }], "matches")])
    physical = writer.calls[0][0].iloc[0]["source_json"]
    assert isinstance(physical, str)
    assert json.loads(physical) == value
    normalized = normalize_rows([{"source_json": value}])
    assert normalize_rows(normalized) == normalized


@pytest.mark.parametrize("value", [None, False, "false", {"flag": False}, [None, False]])
def test_1291_json_encoding_survives_reconciliation_and_repeat_write(value):
    writer = ReconcileWriter()
    row = {"competition_id": "289", "source_season_key": "2017/2019", "source_json": value}
    dataset = TableRows("fotmob_matches", [row], "matches")
    first = FotMobRepository(writer=writer)
    first.commit(_commit(), [dataset])
    stored = writer.rows["fotmob_matches"][0]["source_json"]
    assert json.loads(stored) == value
    second = FotMobRepository(writer=writer)
    second.commit(_commit(run_id="repeat"), [dataset])
    assert len(writer.rows["fotmob_matches"]) == 1
    assert writer.rows["fotmob_matches"][0]["source_json"] == stored


@pytest.mark.parametrize("value", [None, False, True, 0, 1, "false", "null", "0", "text", '{"x":1}', {"x": 1}, [None, False]])
def test_1291_replay_accepts_exact_legacy_json_encoding(value):
    from scrapers.fotmob.repository import _scalar
    writer = ReconcileWriter()
    commit = _commit()
    row = {"competition_id": "289", "source_season_key": "2017/2019", "source_json": value}
    legacy = {**row, "source_json": _scalar(value), "_target_batch_id": commit.batch_id}
    writer.rows["fotmob_matches"] = [legacy.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer)
    repository.commit(commit, [TableRows("fotmob_matches", [row], "matches")])
    assert writer.rows["fotmob_matches"] == [legacy]


def test_1291_legacy_numeric_json_matches_physical_double():
    writer = ReconcileWriter()
    commit = _commit()
    row = {"competition_id": "289", "source_season_key": "2017/2019", "source_json": 1}
    legacy = {**row, "source_json": 1.0, "_target_batch_id": commit.batch_id}
    writer.rows["fotmob_matches"] = [legacy.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    writer.trino.get_table_columns = lambda schema, table: {
        key: "DOUBLE" if key == "source_json" else "VARCHAR" for value in writer.rows[table] for key in value
    }
    repository = FotMobRepository(writer=writer)
    repository.commit(commit, [TableRows("fotmob_matches", [row], "matches")])
    assert writer.rows["fotmob_matches"] == [legacy]


@pytest.mark.parametrize(("stored", "source", "accepted"), [
    (False, 0, False), (True, 1, False), (False, False, True), (True, True, True),
])
def test_1291_legacy_boolean_column_cannot_turn_json_number_into_bool(stored, source, accepted):
    writer = ReconcileWriter()
    commit = _commit()
    row = {"competition_id": "289", "source_season_key": "2017/2019", "source_json": source}
    legacy = {**row, "source_json": stored, "_target_batch_id": commit.batch_id}
    writer.rows["fotmob_matches"] = [legacy.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    writer.trino.get_table_columns = lambda schema, table: {
        key: "BOOLEAN" if key == "source_json" else "VARCHAR" for value in writer.rows[table] for key in value
    }
    repository = FotMobRepository(writer=writer)
    if accepted:
        repository.commit(commit, [TableRows("fotmob_matches", [row], "matches")])
    else:
        with pytest.raises(RuntimeError, match="matching row identity"):
            repository.commit(commit, [TableRows("fotmob_matches", [row], "matches")])
    assert writer.rows["fotmob_matches"] == [legacy]


@pytest.mark.parametrize(("stored", "source"), [
    (None, False), (False, True), ("false", "true"), ("null", "false"),
    ('{"x":1}', {"x": 2}), (0, 1),
])
def test_1291_legacy_json_fallback_rejects_changed_payload(stored, source):
    writer = ReconcileWriter()
    commit = _commit()
    row = {"competition_id": "289", "source_season_key": "2017/2019", "source_json": source}
    legacy = {**row, "source_json": stored, "_target_batch_id": commit.batch_id}
    writer.rows["fotmob_matches"] = [legacy.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer)
    with pytest.raises(RuntimeError, match="matching row identity"):
        repository.commit(commit, [TableRows("fotmob_matches", [row], "matches")])
    assert writer.rows["fotmob_matches"] == [legacy]


class ViewTrino:
    def __init__(self, columns=None):
        self.sql = []
        self.columns = columns

    def table_exists(self, schema, table):
        return table == "fotmob_matches"

    def get_table_columns(self, schema, table):
        return self.columns or [
            "competition_id",
            "source_season_key",
            "match_id",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ]

    def _execute(self, sql):
        self.sql.append(sql)


class ViewWriter(RecordingWriter):
    def __init__(self, columns=None):
        super().__init__()
        self.trino = ViewTrino(columns)

    def _get_trino_manager(self):
        return self.trino


class LeaderboardCategoriesTrino(ViewTrino):
    """Trino, у которого есть только таблица категорий лидербордов (#2096)."""

    def table_exists(self, schema, table):
        return table == "fotmob_leaderboard_categories"

    def get_table_columns(self, schema, table):
        return [
            "competition_id",
            "source_season_key",
            "participant_type",
            "source_order",
            "name",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ]


class LeaderboardCategoriesViewWriter(ViewWriter):
    def __init__(self):
        super().__init__()
        self.trino = LeaderboardCategoriesTrino()


def _category_current_key(row):
    """Ключ текущего вида строки категорий — тот же порядок, что в spec."""

    return tuple(
        str(row[column])
        for column in CURRENT_VIEW_SPECS["fotmob_leaderboard_categories"][1]
    )


class CatalogSnapshotTrino:
    def __init__(self):
        self.sql = []

    def table_exists(self, schema, table):
        return table == "fotmob_competitions"

    def execute_query(self, sql):
        self.sql.append(sql)
        return []


class CatalogSnapshotWriter(RecordingWriter):
    def __init__(self):
        super().__init__()
        self.trino = CatalogSnapshotTrino()

    def _get_trino_manager(self):
        return self.trino


class MissingPlayerTrino:
    def __init__(self, *, tables=None, rows=None):
        self.tables = set(
            tables
            or {
                "fotmob_squad_snapshots_current",
                "fotmob_player_snapshots_current",
            }
        )
        self.rows = list(rows or [])
        self.sql = []

    def table_exists(self, schema, table):
        return table in self.tables

    def execute_query(self, sql):
        self.sql.append(sql)
        return self.rows


class MissingPlayerWriter(RecordingWriter):
    def __init__(self, **kwargs):
        super().__init__()
        self.trino = MissingPlayerTrino(**kwargs)

    def _get_trino_manager(self):
        return self.trino


class ScopeEvidenceTrino:
    def __init__(self, probe_attempt_count=0):
        self.sql = []
        self.probe_attempt_count = probe_attempt_count

    def table_exists(self, schema, table):
        return table == "fotmob_competition_scope_observations"

    def execute_query(self, sql):
        self.sql.append(sql)
        return [
            (
                "47",
                "Premier League",
                "Premier League",
                "male",
                "adult",
                "league",
                "success",
                "included",
                "structurally confirmed adult men's competition",
                "include_structural_male_adult",
                "fotmob-men-v1",
                "b" * 64,
                "c" * 64,
                "d" * 64,
                0,
                self.probe_attempt_count,
                None,
                datetime(2026, 8, 8, 10),
            )
        ]


class ScopeEvidenceWriter(RecordingWriter):
    def __init__(self, probe_attempt_count=0):
        super().__init__()
        self.trino = ScopeEvidenceTrino(probe_attempt_count)

    def _get_trino_manager(self):
        return self.trino


class EntityAttemptTrino:
    def __init__(self):
        self.sql = []

    def execute_query(self, sql):
        self.sql.append(sql)
        return [
            (
                "target-key",
                "batch-id",
                None,
                None,
                PARSER_VERSION,
                "retryable_failure",
                False,
                datetime(2026, 8, 8, 9),
                datetime(2026, 8, 8, 10),
                "{}",
                "{}",
                "http_error",
            )
        ]


class EntityAttemptWriter(RecordingWriter):
    def __init__(self):
        super().__init__()
        self.trino = EntityAttemptTrino()

    def _get_trino_manager(self):
        return self.trino


def _commit(**overrides):
    values = {
        "run_id": "run-1",
        "target_type": "season",
        "target_key": "https://www.fotmob.com/api/data/leagues?id=289&season=2017%2F2019",
        "competition_id": "289",
        "source_season_key": "2017/2019",
        "status": ManifestStatus.SUCCESS,
        "content_hash": "a" * 64,
        "raw_uri": "file:///raw/a.json.gz",
        "fetched_at": datetime(2026, 7, 11, 8, 30),
    }
    values.update(overrides)
    return TargetCommit(**values)


def test_target_batch_id_is_replay_stable_and_parser_sensitive():
    first = deterministic_target_batch_id("target", "hash", "parser-v1")
    assert first == deterministic_target_batch_id("target", "hash", "parser-v1")
    assert first != deterministic_target_batch_id("target", "hash", "parser-v2")


def test_memory_scope_attempts_are_durable_contract_bound_and_incremented():
    repository = MemoryFotMobRepository()
    attempted_at = datetime(2026, 8, 8, 10)
    first = repository.record_scope_attempt(
        run_id="run-1",
        competition_id=47,
        source_season_key="2025 Apertura",
        plan_signature="fmplan1-one",
        outcome="retryable",
        reason="HTTP 503",
        last_attempt_at=attempted_at,
        next_retry_at=attempted_at + timedelta(minutes=15),
        attempt_identities=("raw-attempt-1",),
    )
    second = repository.record_scope_attempt(
        run_id="run-2",
        competition_id=47,
        source_season_key="2025 Apertura",
        plan_signature="fmplan1-one",
        outcome="success",
        reason="scope completion committed",
        last_attempt_at=attempted_at + timedelta(minutes=20),
        attempt_identities=("raw-attempt-2",),
    )

    assert first.attempt_count == 1
    assert second.attempt_count == 2
    assert repository.scope_attempt_states("fmplan1-one") == {
        (47, "2025 Apertura"): second
    }
    assert repository.scope_attempt_states("fmplan1-other") == {}
    commits = [c for c in repository.commits if c.target_type == "scope_attempt"]
    assert [c.entity_id for c in commits] == ["fmplan1-one", "fmplan1-one"]
    assert commits[0].attempts == 0  # transport retry counters are not overloaded

    retried_same_run = repository.record_scope_attempt(
        run_id="run-2",
        competition_id=47,
        source_season_key="2025 Apertura",
        plan_signature="fmplan1-one",
        outcome="success",
        reason="Airflow retried the same generation",
        last_attempt_at=attempted_at + timedelta(minutes=21),
    )
    assert retried_same_run.attempt_count == 2


def test_scope_attempt_retry_due_survives_an_attempt_longer_than_its_backoff():
    """Скоуп, работавший дольше окна повтора, не приносит просроченный срок.

    Бэкофф отсчитывается от начала работы над скоупом, а попытка фиксируется в
    её конце: у скоупа, качавшего игроков часами, next_retry_at оказывался в
    прошлом, и приёмка каталога краснила ран целиком.
    """

    repository = MemoryFotMobRepository()
    started_at = datetime(2026, 8, 12, 20, 17)
    finished_at = datetime(2026, 8, 12, 23, 4)
    overdue = repository.record_scope_attempt(
        run_id="run-1",
        competition_id=489,
        source_season_key="2026/2027",
        plan_signature="fmplan1-one",
        outcome="retryable",
        reason="scope 489=2026/2027 incomplete",
        last_attempt_at=finished_at,
        next_retry_at=started_at + timedelta(hours=1),
        attempt_identities=("run-1:489=2026/2027",),
    )
    assert overdue.next_retry_at > overdue.last_attempt_at

    honest = repository.record_scope_attempt(
        run_id="run-2",
        competition_id=490,
        source_season_key="2026/2027",
        plan_signature="fmplan1-one",
        outcome="deferred",
        reason="run deadline deferred scope",
        last_attempt_at=finished_at,
        next_retry_at=finished_at + timedelta(minutes=15),
        attempt_identities=("run-2:490=2026/2027",),
    )
    assert honest.next_retry_at == finished_at + timedelta(minutes=15)


class ScopeAttemptTrino:
    """Trino, отдающий одну прошлую попытку и считающий обращения к журналу."""

    def __init__(self):
        self.sql = []

    def table_exists(self, _schema, _table):
        # Единый путь записи сверяет пачку с хранилищем перед записью и при
        # batch_size=1 тоже — заглушка обязана отвечать на тот же вопрос, что и
        # настоящий Trino.
        return False

    def execute_query(self, sql):
        self.sql.append(sql)
        return [
            (
                "47",
                "2025/2026",
                "fmplan1-journal",
                datetime(2026, 8, 8, 9),
                None,
                json.dumps(
                    {
                        "plan_signature": "fmplan1-journal",
                        "attempt_count": 1,
                        "last_attempt_at": "2026-08-08T09:00:00+00:00",
                        "next_retry_at": None,
                        "outcome": "retryable",
                        "reason": "HTTP 503",
                        "attempt_identities": ["run-0:47=2025/2026"],
                        "run_id": "run-0",
                    }
                ),
            )
        ]

    @property
    def attempt_queries(self):
        return [sql for sql in self.sql if "target_type = 'scope_attempt'" in sql]


class ScopeAttemptWriter(RecordingWriter):
    def __init__(self):
        super().__init__()
        self.trino = ScopeAttemptTrino()

    def _get_trino_manager(self):
        return self.trino


def test_scope_attempt_journal_is_read_once_per_run():
    """Карта попыток читается одним оконным запросом, а не на каждую попытку.

    Под контентной подписью запрос возвращал ноль строк и его цена была
    незаметна. Под стабильной он проходит по всей истории полосы, а
    record_scope_attempt зовёт его на каждый из ~460 скоупов — это тот самый
    узел, из-за которого ран упирается в Trino вместо источника.
    """

    writer = ScopeAttemptWriter()
    repository = FotMobRepository(writer=writer)

    before = repository.scope_attempt_states("fmplan1-journal")
    assert before[(47, "2025/2026")].attempt_count == 1

    for index in range(3):
        repository.record_scope_attempt(
            run_id="run-1",
            competition_id=100 + index,
            source_season_key="2025/2026",
            plan_signature="fmplan1-journal",
            outcome="success",
            reason="scope completion committed",
            last_attempt_at=datetime(2026, 8, 8, 10, index),
            attempt_identities=(f"run-1:{100 + index}=2025/2026",),
        )

    assert len(writer.trino.attempt_queries) == 1
    after = repository.scope_attempt_states("fmplan1-journal")
    assert sorted(identity[0] for identity in after) == [47, 100, 101, 102]

    # read-your-writes переживает flush(): pending-манифест очищается, и без
    # собственного среза счётчик попыток поехал бы назад.
    repository.flush()
    flushed = repository.scope_attempt_states("fmplan1-journal")
    assert sorted(identity[0] for identity in flushed) == [47, 100, 101, 102]
    assert len(writer.trino.attempt_queries) == 1


def test_source_gap_requires_two_distinct_successful_attempt_identities():
    repository = MemoryFotMobRepository()

    with pytest.raises(ValueError, match="two distinct"):
        repository.record_scope_attempt(
            run_id="run-1",
            competition_id=47,
            source_season_key="2025/2026",
            plan_signature="fmplan1-one",
            outcome="source_gap",
            reason="finished match payload absent",
            attempt_identities=("only-one",),
        )


def test_catalog_observation_identity_is_separate_from_content_identity():
    first = deterministic_target_batch_id(
        "catalog", "same-content", PARSER_VERSION, "run-1"
    )
    second = deterministic_target_batch_id(
        "catalog", "same-content", PARSER_VERSION, "run-2"
    )
    assert first != second


def test_native_parser_contract_is_v2_and_playoff_key_uses_match_ids():
    assert PARSER_VERSION == "fotmob-native-v2"
    assert "match_ids" in CURRENT_VIEW_SPECS["fotmob_playoff_brackets"][1]
    assert REPLACE_TARGET_MANIFEST_IDENTITIES["fotmob_leaderboards"] == (
        "target_type",
        "competition_id",
        "source_season_key",
        "entity_id",
    )


def test_heatmap_identity_is_a_match_scoped_replace_target():
    table = "fotmob_heatmap_player_identities"
    assert TABLE_PARTITIONS[table] == ("competition_id", "source_season_key")
    assert CURRENT_VIEW_SPECS[table] == (
        "heatmap_identity",
        ("competition_id", "source_season_key", "match_id", "player_key"),
    )
    assert table in REPLACE_TARGET_CURRENT_TABLES
    assert REPLACE_TARGET_MANIFEST_IDENTITIES[table] == ("target_type", "entity_id")


def test_competition_season_partitioned_current_views_prefix_partition_keys():
    for table, partitions in TABLE_PARTITIONS.items():
        if partitions == ("competition_id", "source_season_key") and table in CURRENT_VIEW_SPECS:
            assert CURRENT_VIEW_SPECS[table][1][:2] == (
                "competition_id",
                "source_season_key",
            )

    heatmap_columns = {
        "fotmob_heatmap_assets": [
            "competition_id",
            "source_season_key",
            "match_id",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ],
        "fotmob_heatmap_points": [
            "competition_id",
            "source_season_key",
            "match_id",
            "player_id",
            "point_index",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ],
        "fotmob_heatmap_player_identities": [
            "competition_id",
            "source_season_key",
            "match_id",
            "player_key",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ],
    }

    class HeatmapViewTrino(ViewTrino):
        def table_exists(self, schema, table):
            return table in heatmap_columns

        def get_table_columns(self, schema, table):
            return heatmap_columns[table]

    writer = ViewWriter()
    writer.trino = HeatmapViewTrino()
    created = FotMobRepository(writer=writer).ensure_current_views()

    assert len(created) == 3
    assert len(writer.trino.sql) == 3
    for sql in writer.trino.sql:
        normalized = " ".join(sql.split())
        assert 'PARTITION BY r."competition_id", r."source_season_key", r."match_id"' in normalized


def _scope_evidence(
    competition_id=47,
    *,
    observed_at=datetime(2026, 8, 8, 10),
    decision=ScopeDecision.INCLUDED,
):
    return CompetitionScopeEvidence(
        competition_id=competition_id,
        catalog_name="Premier League",
        profile_name="Premier League",
        source_gender="male",
        source_age_group="adult",
        source_type="league",
        probe_status=ProbeStatus.SUCCESS,
        decision=decision,
        reason="structurally confirmed adult men's competition",
        policy_rule="include_structural_male_adult",
        classifier_version="fotmob-men-v1",
        profile_target_key="b" * 64,
        profile_content_hash="c" * 64,
        catalog_fingerprint="d" * 64,
        authoritative_miss_count=0,
        next_probe_at=None,
        observed_at=observed_at,
    )


def test_scope_observation_table_and_current_view_are_profile_manifest_gated():
    assert TABLE_PARTITIONS["fotmob_competition_scope_observations"] == (
        "competition_id",
    )


def test_repository_creates_stable_scope_and_heatmap_identity_schemas():
    writer = ViewWriter()

    FotMobRepository(writer=writer).ensure_schema()

    assert len(writer.trino.sql) == 4
    evidence_sql = " ".join(writer.trino.sql[1].split())
    assert "fotmob_competition_scope_observations" in evidence_sql
    assert "authoritative_miss_count INTEGER" in evidence_sql
    assert "probe_attempt_count INTEGER" in evidence_sql
    assert "partitioning = ARRAY['competition_id']" in evidence_sql
    migration_sql = " ".join(writer.trino.sql[2].split())
    assert "ADD COLUMN IF NOT EXISTS probe_attempt_count INTEGER" in migration_sql
    identity_sql = " ".join(writer.trino.sql[3].split())
    assert "CREATE TABLE IF NOT EXISTS" in identity_sql
    assert "fotmob_heatmap_player_identities" in identity_sql
    for fragment in (
        "player_key_suffix BIGINT",
        "candidate_count INTEGER",
        "fotmob_player_id BIGINT",
        "candidate_fotmob_player_ids_json VARCHAR",
        "heatmap_batch_id VARCHAR",
        "parent_content_hash VARCHAR",
        "asset_content_hash VARCHAR",
        "partitioning = ARRAY['competition_id', 'source_season_key']",
    ):
        assert fragment in identity_sql
    assert CURRENT_VIEW_SPECS["fotmob_competition_scope_observations"] == (
        "competition_profile",
        ("competition_id",),
    )


def test_memory_latest_scope_evidence_ignores_uncommitted_rows_and_selects_latest():
    repository = MemoryFotMobRepository()
    older = _scope_evidence(observed_at=datetime(2026, 8, 7, 10))
    newer = _scope_evidence(
        observed_at=datetime(2026, 8, 8, 10),
        decision=ScopeDecision.EXCLUDED,
    )
    for run_id, evidence in (("old", older), ("new", newer)):
        commit = _commit(
            run_id=run_id,
            target_type="competition_profile",
            target_key=evidence.profile_target_key,
            competition_id=str(evidence.competition_id),
            content_hash=evidence.profile_content_hash,
            observation_id=run_id,
        )
        repository.commit(
            commit,
            [
                TableRows(
                    "fotmob_competition_scope_observations",
                    [{**asdict(evidence), "discovery_run_id": run_id}],
                    "competition_scope_observations",
                )
            ],
        )
    repository.tables["fotmob_competition_scope_observations"].append(
        {
            **asdict(
                _scope_evidence(
                    observed_at=datetime(2026, 8, 9, 10),
                    decision=ScopeDecision.REVIEW_REQUIRED,
                )
            ),
            "discovery_run_id": "crashed",
            "_target_batch_id": "never-committed",
        }
    )

    latest = repository.latest_scope_evidence([47, 999])

    assert latest == {47: newer}


def test_iceberg_latest_scope_evidence_joins_only_committed_profile_manifests():
    writer = ScopeEvidenceWriter()
    repository = FotMobRepository(writer=writer)

    latest = repository.latest_scope_evidence([47, 999])

    assert latest[47] == _scope_evidence()
    sql = " ".join(writer.trino.sql[0].split())
    assert "target_type = 'competition_profile'" in sql
    assert "status IN ('success', 'not_modified')" in sql
    assert "m.batch_id = e._target_batch_id" in sql
    assert "PARTITION BY e.competition_id" in sql


def test_latest_scope_evidence_preserves_legacy_null_probe_attempt_count():
    repository = FotMobRepository(writer=ScopeEvidenceWriter(None))

    latest = repository.latest_scope_evidence([47])

    assert latest[47].probe_attempt_count is None


def test_repository_writes_physical_rows_before_success_manifest():
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer)
    commit = _commit()

    paths = repository.commit(
        commit,
        [
            TableRows(
                table="fotmob_matches",
                entity_type="matches",
                partition_cols=("competition_id", "source_season_key"),
                rows=[
                    {
                        "competition_id": "289",
                        "source_season_key": "2017/2019",
                        "match_id": "1",
                        "source_json": {"status": {"finished": False}},
                    }
                ],
            )
        ],
    )

    assert paths == [
        "iceberg.bronze.fotmob_matches",
        "iceberg.bronze.fotmob_ingest_manifest",
    ]
    assert [call[1]["table"] for call in writer.calls] == [
        "fotmob_matches",
        "fotmob_ingest_manifest",
    ]
    physical = writer.calls[0][0].iloc[0]
    manifest = writer.calls[1][0].iloc[0]
    assert physical["source_season_key"] == "2017/2019"
    assert physical["source_json"] == '{"status":{"finished":false}}'
    assert physical["_target_batch_id"] == commit.batch_id
    assert manifest["status"] == "success"
    assert manifest["actual_counts_json"] == '{"matches":1}'


def test_non_success_manifest_cannot_publish_rows():
    repository = MemoryFotMobRepository()
    with pytest.raises(ValueError, match="cannot carry|failed targets"):
        repository.commit(
            _commit(status=ManifestStatus.SCHEMA_DRIFT),
            [TableRows("fotmob_matches", [{"match_id": "1"}], "matches")],
        )


def test_manifest_count_mismatch_fails_before_storage_write():
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer)
    with pytest.raises(ValueError, match="actual counts disagree"):
        repository.commit(
            _commit(actual_counts={"matches": 2}),
            [TableRows("fotmob_matches", [{"match_id": "1"}], "matches")],
        )
    assert writer.calls == []


def test_source_expected_count_mismatch_fails_before_storage_write():
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer)
    with pytest.raises(ValueError, match="source expected counts disagree"):
        repository.commit(
            _commit(expected_counts={"matches": 2}),
            [TableRows("fotmob_matches", [{"match_id": "1"}], "matches")],
        )
    assert writer.calls == []


def test_normalize_rows_serializes_mixed_nested_values_without_arrow_coercion():
    rows = normalize_rows(
        [
            {
                "id": 1,
                "details": {"height": 180},
                "items": [1, "2"],
            }
        ]
    )
    assert rows == [
        {
            "id": 1,
            "details": '{"height":180}',
            "items": '[1,"2"]',
        }
    ]


def test_normalize_rows_turns_non_finite_values_into_null():
    # #1384: FotMob leaderboards sent StatValue "Infinity"; DOUBLE guard rejects it.
    rows = normalize_rows(
        [
            {
                "a": "Infinity",
                "b": "-Infinity",
                "c": "NaN",
                "d": float("inf"),
                "e": float("-inf"),
                "f": float("nan"),
                "g": 1.5,
                "h": "1.5",
                "i": "Infinity Ltd",
                "j": 0,
            }
        ]
    )
    assert rows == [
        {
            "a": None,
            "b": None,
            "c": None,
            "d": None,
            "e": None,
            "f": None,
            "g": 1.5,
            "h": "1.5",
            "i": "Infinity Ltd",
            "j": 0,
        }
    ]


def test_commit_hands_non_finite_leaderboard_values_to_double_guard_as_null():
    # #1384: the live wave died in TrinoTableManager._format_sql_value on
    # stat_value 'Infinity'; the committed frame must render as SQL NULL.
    from unittest.mock import MagicMock, patch

    with patch.dict("sys.modules", {"trino": MagicMock(), "trino.dbapi": MagicMock()}):
        from scrapers.base.trino_manager import TrinoTableManager

        manager = TrinoTableManager()
    scope = {"competition_id": "289", "source_season_key": "2017/2019"}
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer)
    repository.commit(
        _commit(),
        [
            TableRows(
                table="fotmob_leaderboards",
                entity_type="leaderboards",
                rows=[
                    {
                        **scope,
                        "player_id": "1",
                        "stat_value": "Infinity",
                        "sub_stat_value": float("inf"),
                    },
                    {
                        **scope,
                        "player_id": "2",
                        "stat_value": 2.5,
                        "sub_stat_value": "-Infinity",
                    },
                ],
            )
        ],
    )

    assert writer.calls[0][1]["table"] == "fotmob_leaderboards"
    frame = writer.calls[0][0]
    rendered = [
        [manager._format_sql_value(value, "DOUBLE") for value in frame[column]]
        for column in ("stat_value", "sub_stat_value")
    ]
    assert rendered == [["NULL", "CAST(2.5 AS DOUBLE)"], ["NULL", "NULL"]]
    with pytest.raises(ValueError, match="incompatible with DOUBLE"):
        manager._format_sql_value("Infinity", "DOUBLE")


def test_exact_source_season_keys_do_not_collide():
    repository = MemoryFotMobRepository()
    repository.record(_commit(source_season_key="2017/2019", target_key="a"))
    repository.record(_commit(source_season_key="2017/2018", target_key="b"))
    assert {item.source_season_key for item in repository.commits} == {
        "2017/2019",
        "2017/2018",
    }


def test_current_view_exposes_only_manifest_commits_and_deduplicates_natural_key():
    writer = ViewWriter()
    repository = FotMobRepository(writer=writer)

    created = repository.ensure_current_views()

    assert created == ["iceberg.bronze.fotmob_matches_current"]
    sql = writer.trino.sql[0]
    assert "status IN ('success', 'not_modified')" in sql
    assert "'not_available'" in sql
    assert f"parser_version = '{PARSER_VERSION}'" in sql
    assert f"parser_version = '{LEGACY_PARSER_VERSION}'" in sql
    assert "CASE WHEN parser_version =" in sql
    assert "CASE WHEN c.parser_version =" in sql
    assert "PARTITION BY target_type, competition_id, source_season_key" in sql
    assert "target_rn = 1" in sql
    assert "c.batch_id = r._target_batch_id" in sql
    assert 'r."competition_id", r."source_season_key", r."match_id"' in sql
    assert "ROW_NUMBER()" in sql


def test_current_view_rolls_from_last_good_v1_to_v2_replacement_or_tombstone():
    writer = ViewWriter()
    FotMobRepository(writer=writer).ensure_current_views()
    sql = " ".join(writer.trino.sql[0].split())

    assert (
        f"parser_version = '{PARSER_VERSION}' AND status IN ( "
        "'success', 'not_modified', 'not_available' )"
    ) in sql
    assert (
        f"parser_version = '{LEGACY_PARSER_VERSION}' "
        "AND status IN ('success', 'not_modified')"
    ) in sql
    assert (
        f"ORDER BY CASE WHEN parser_version = '{PARSER_VERSION}' "
        "THEN 1 ELSE 0 END DESC, COALESCE("
    ) in sql
    assert "WHERE target_rn = 1 AND status IN ('success', 'not_modified')" in sql


def test_2096_leaderboard_categories_current_key_keeps_same_order_different_name():
    """Имя категории — часть ключа текущего вида (#2096).

    Источник рекламирует командную и игроковую доски под одним source_order:
    старый ключ оставлял в current только одну из них и молча терял вторую.
    Манифест имён не знает, поэтому идентичность снимка не меняется.
    """

    assert CURRENT_VIEW_SPECS["fotmob_leaderboard_categories"] == (
        "league_season",
        (
            "competition_id",
            "source_season_key",
            "participant_type",
            "source_order",
            "name",
        ),
    )
    assert REPLACE_TARGET_MANIFEST_IDENTITIES["fotmob_leaderboard_categories"] == (
        "target_type",
        "competition_id",
        "source_season_key",
    )

    shared = {
        "competition_id": "289",
        "source_season_key": "2025/2026",
        "participant_type": "team",
        "source_order": "5",
    }
    clean_sheet = {**shared, "name": "clean_sheet_team"}
    squad_value = {**shared, "name": "squad_value_team"}
    assert _category_current_key(clean_sheet) != _category_current_key(squad_value)
    assert _category_current_key(clean_sheet) == _category_current_key(
        {**clean_sheet, "_observed_at": "later"}
    )

    writer = LeaderboardCategoriesViewWriter()
    created = FotMobRepository(writer=writer).ensure_current_views()

    assert created == ["iceberg.bronze.fotmob_leaderboard_categories_current"]
    sql = " ".join(writer.trino.sql[0].split())
    assert (
        'PARTITION BY r."competition_id", r."source_season_key", '
        'r."participant_type", r."source_order", r."name"'
    ) in sql
    assert "PARTITION BY target_type, competition_id, source_season_key" in sql


def test_entity_tombstone_supersedes_previous_success_for_skip_state():
    repository = MemoryFotMobRepository()
    success = _commit(target_type="match", target_key="match-1", entity_id="1")
    repository.record(success)
    repository.record(
        _commit(
            target_type="match",
            target_key="match-1",
            entity_id="1",
            status=ManifestStatus.NOT_AVAILABLE,
        )
    )

    assert repository.latest_success("match-1") is None
    assert repository.latest_entity_success("match", "1") is None


def test_iceberg_latest_entity_attempt_includes_failure_statuses():
    writer = EntityAttemptWriter()
    repository = FotMobRepository(writer=writer)

    latest = repository.latest_entity_attempt("competition_seasons", 47)

    assert latest is not None
    assert latest["status"] == "retryable_failure"
    assert latest["error_code"] == "http_error"
    assert latest["completed_at"] == datetime(2026, 8, 8, 10)
    sql = " ".join(writer.trino.sql[0].split())
    assert "target_type = 'competition_seasons'" in sql
    assert "entity_id = '47'" in sql
    assert "retryable_failure" in sql
    assert "schema_drift" in sql


def test_competition_discovery_times_reads_one_batch_and_merges_buffered_attempts(monkeypatch):
    writer = EntityAttemptWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)
    database = sqlite3.connect(":memory:")
    database.execute("CREATE TABLE manifest (entity_id, completed_at, target_type, parser_version, status)")
    database.executemany(
        "INSERT INTO manifest VALUES (?, ?, ?, ?, ?)",
        [
            ("47", "2026-08-01", "competition_seasons", PARSER_VERSION, "success"),
            ("47", "2026-08-04", "competition_seasons", PARSER_VERSION, "schema_drift"),
            ("47", "2026-08-05", "competition_seasons", LEGACY_PARSER_VERSION, "success"),
            ("47", "2026-08-06", "competition_seasons", PARSER_VERSION, "unknown_status"),
            ("48", "2026-08-01", "competition_seasons", PARSER_VERSION, "success"),
            ("49", "2026-08-07", "competition_profile", PARSER_VERSION, "success"),
            ("999", "2026-08-01", "competition_seasons", PARSER_VERSION, "success"),
        ],
    )
    queries = []

    def select(sql):
        queries.append(sql)
        return database.execute(sql.replace("iceberg.bronze.fotmob_ingest_manifest", "manifest")).fetchall()

    monkeypatch.setattr(writer.trino, "execute_query", select)
    for entity_id in ("47", "48"):
        repository.record(_commit(
            target_type="competition_seasons", entity_id=entity_id, target_key=entity_id,
            status=ManifestStatus.RETRYABLE_FAILURE,
            completed_at=datetime(2026, 8, 3, 3, tzinfo=timezone(timedelta(hours=3))),
        ))
    assert repository.competition_discovery_times([]) == {}
    assert repository.competition_discovery_times(range(1, 453)) == {
        47: datetime(2026, 8, 4), 48: datetime(2026, 8, 3),
    }
    assert len(queries) == 1
    database.close()


def test_memory_latest_success_can_be_scoped_to_current_writer_run():
    repository = MemoryFotMobRepository()
    prior = _commit(
        run_id="prior-generation",
        target_type="player",
        target_key="a" * 64,
        entity_id="10",
    )
    repository.record(prior)
    repository.record(
        _commit(
            run_id="current-generation",
            target_type="player",
            target_key="b" * 64,
            entity_id="10",
        )
    )

    assert (
        repository.latest_success(prior.target_key, run_id="prior-generation")["run_id"]
        == "prior-generation"
    )
    assert (
        repository.latest_success(prior.target_key, run_id="current-generation") is None
    )
    assert (
        repository.latest_entity_success("player", 10, run_id="current-generation")[
            "target_key"
        ]
        == "b" * 64
    )
    assert (
        repository.latest_entity_success("player", 10, run_id="missing-generation")
        is None
    )


def test_memory_raw_target_prefers_v2_and_tombstone_blocks_older_payload():
    repository = MemoryFotMobRepository()
    repository.record(
        _commit(
            run_id="legacy",
            target_type="player",
            target_key="a" * 64,
            entity_id="10",
            parser_version=LEGACY_PARSER_VERSION,
            completed_at=datetime(2026, 7, 20, 8, 30),
        )
    )
    repository.record(
        _commit(
            run_id="native",
            target_type="player",
            target_key="b" * 64,
            entity_id="10",
            parser_version=PARSER_VERSION,
            completed_at=datetime(2026, 7, 19, 8, 30),
        )
    )

    raw = repository.latest_entity_raw_target("player", 10)
    assert raw is not None
    assert raw["target_key"] == "b" * 64
    assert raw["parser_version"] == PARSER_VERSION

    repository.record(
        _commit(
            run_id="native-tombstone",
            target_type="player",
            target_key="c" * 64,
            entity_id="10",
            parser_version=PARSER_VERSION,
            status=ManifestStatus.NOT_AVAILABLE,
            completed_at=datetime(2026, 7, 21, 8, 30),
            raw_uri=None,
        )
    )

    assert repository.latest_entity_raw_target("player", 10) is None


def test_memory_raw_bearing_not_available_is_replayable():
    repository = MemoryFotMobRepository()
    repository.record(
        _commit(
            run_id="legacy-null-player",
            target_type="player",
            target_key="d" * 64,
            entity_id="10",
            parser_version=LEGACY_PARSER_VERSION,
            status=ManifestStatus.NOT_AVAILABLE,
        )
    )

    raw = repository.latest_entity_raw_target("player", 10)

    assert raw is not None
    assert raw["target_key"] == "d" * 64
    assert raw["status"] == ManifestStatus.NOT_AVAILABLE.value


def test_current_view_fails_closed_when_any_natural_key_column_is_missing():
    writer = ViewWriter(
        [
            "competition_id",
            "source_season_key",
            "_target_batch_id",
            "_observed_at",
            "_ingested_at",
        ]
    )

    with pytest.raises(ValueError, match="match_id"):
        FotMobRepository(writer=writer).ensure_current_views()


def test_current_view_fails_closed_without_manifest_batch_column():
    writer = ViewWriter(
        [
            "competition_id",
            "source_season_key",
            "match_id",
            "_observed_at",
            "_ingested_at",
        ]
    )

    with pytest.raises(ValueError, match="_target_batch_id"):
        FotMobRepository(writer=writer).ensure_current_views()


def test_memory_completion_markers_are_exact_signature_and_season_scoped(monkeypatch):
    monkeypatch.setattr(
        "scrapers.fotmob.repository.utc_now", lambda: datetime(2026, 7, 11, 8, 30)
    )
    repository = MemoryFotMobRepository()
    repository.record(
        _commit(
            target_type="scope_completion",
            target_key="scope-a",
            entity_id="fmplan1-a",
            source_season_key="2017/2019",
        )
    )
    repository.record(
        _commit(
            target_type="scope_completion",
            target_key="scope-b",
            entity_id="fmplan1-b",
            source_season_key="2017/2018",
        )
    )
    repository.record(
        _commit(
            target_type="competition_completion",
            target_key="competition-a",
            entity_id="fmplan1-a",
            source_season_key=None,
        )
    )

    assert repository.completed_scope_keys("fmplan1-a") == {(289, "2017/2019")}
    assert repository.completed_scope_keys("fmplan1-b") == {(289, "2017/2018")}
    assert repository.completed_competition_ids("fmplan1-a") == {289}
    assert repository.scope_completion_times("fmplan1-a") == {
        (289, "2017/2019"): datetime(2026, 7, 11, 8, 30)
    }
    assert repository.competition_completion_times("fmplan1-a") == {
        289: datetime(2026, 7, 11, 8, 30)
    }


def test_memory_completion_resume_is_scoped_to_exact_publication_run_id():
    repository = MemoryFotMobRepository()
    repository.record(
        _commit(
            run_id="prior-generation",
            target_type="scope_completion",
            target_key="scope-prior",
            entity_id="fmplan1-scope",
            source_season_key="2017/2019",
        )
    )
    repository.record(
        _commit(
            run_id="current-generation",
            target_type="scope_completion",
            target_key="scope-current",
            entity_id="fmplan1-scope",
            source_season_key="2017/2018",
        )
    )
    repository.record(
        _commit(
            run_id="prior-generation",
            target_type="competition_completion",
            target_key="transfer-prior",
            entity_id="fmplan1-transfer",
            source_season_key=None,
        )
    )
    repository.record(
        _commit(
            run_id="current-generation",
            target_type="competition_completion",
            target_key="transfer-current",
            entity_id="fmplan1-transfer",
            source_season_key=None,
            competition_id="47",
        )
    )

    assert repository.completed_scope_keys("fmplan1-scope") == {
        (289, "2017/2019"),
        (289, "2017/2018"),
    }
    assert repository.completed_scope_keys(
        "fmplan1-scope", run_id="current-generation"
    ) == {(289, "2017/2018")}
    assert repository.completed_competition_ids(
        "fmplan1-transfer", run_id="current-generation"
    ) == {47}
    assert (
        repository.completed_competition_ids(
            "fmplan1-transfer", run_id="missing-generation"
        )
        == set()
    )


def test_issue930_resume_does_not_count_any_of_158_prior_generation_scopes():
    scope_file = (
        Path(__file__).resolve().parents[3]
        / "configs"
        / "fotmob"
        / "issue-930-scopes.txt"
    )
    scopes = [
        (int(line.split("=", 1)[0]), line.split("=", 1)[1])
        for line in scope_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(scopes) == 158
    repository = MemoryFotMobRepository()
    for index, (competition_id, season) in enumerate(scopes):
        repository.record(
            _commit(
                run_id="prior-generation",
                target_type="scope_completion",
                target_key=f"{index + 1:064x}",
                competition_id=str(competition_id),
                source_season_key=season,
                entity_id="fmplan1-issue930",
            )
        )

    assert len(repository.completed_scope_keys("fmplan1-issue930")) == 158
    assert (
        repository.completed_scope_keys("fmplan1-issue930", run_id="current-generation")
        == set()
    )


def test_memory_current_squad_ids_come_only_from_latest_team_batch():
    repository = MemoryFotMobRepository()
    old = _commit(
        target_type="team",
        target_key="team-old",
        entity_id="1",
        source_season_key=None,
        content_hash="1" * 64,
    )
    repository.commit(
        old,
        [
            TableRows(
                "fotmob_squad_snapshots",
                [
                    {"team_id": "1", "member_type": "player", "member_id": "10"},
                    {"team_id": "1", "member_type": "coach", "member_id": "11"},
                ],
                "squad_snapshots",
            )
        ],
    )
    newest = _commit(
        target_type="team",
        target_key="team-new",
        entity_id="1",
        source_season_key=None,
        content_hash="2" * 64,
    )
    repository.commit(
        newest,
        [
            TableRows(
                "fotmob_squad_snapshots",
                [{"team_id": "1", "member_type": "player", "member_id": "20"}],
                "squad_snapshots",
            )
        ],
    )

    assert repository.current_squad_player_ids(1) == {20}


def test_missing_current_squad_player_ids_uses_bounded_current_view_anti_join():
    writer = MissingPlayerWriter(rows=[(21,), (40,)])
    repository = FotMobRepository(writer=writer)

    assert repository.missing_current_squad_player_ids(2) == [21, 40]

    assert len(writer.trino.sql) == 1
    sql = writer.trino.sql[0]
    assert "fotmob_squad_snapshots_current" in sql
    assert "fotmob_player_snapshots_current" in sql
    assert "LEFT JOIN" in sql
    assert "member_type = 'player'" in sql
    assert "TRY_CAST(s.member_id AS BIGINT) > 0" in sql
    assert "p.player_id IS NULL" in sql
    assert "ORDER BY player_id" in sql
    assert "LIMIT 2" in sql


def test_missing_current_squad_player_ids_requires_both_current_views():
    writer = MissingPlayerWriter(tables={"fotmob_squad_snapshots_current"})
    repository = FotMobRepository(writer=writer)

    with pytest.raises(RuntimeError, match="current view is unavailable"):
        repository.missing_current_squad_player_ids(10)
    assert writer.trino.sql == []


@pytest.mark.parametrize("limit", [0, -1])
def test_missing_current_squad_player_ids_rejects_non_positive_limit(limit):
    with pytest.raises(ValueError, match="limit must be positive"):
        MemoryFotMobRepository().missing_current_squad_player_ids(limit)


def test_memory_missing_current_squad_players_are_unique_sorted_and_limited():
    repository = MemoryFotMobRepository()
    repository.commit(
        _commit(
            target_type="team",
            target_key="team-old",
            entity_id="1",
            content_hash="1" * 64,
        ),
        [
            TableRows(
                "fotmob_squad_snapshots",
                [{"team_id": "1", "member_type": "player", "member_id": "10"}],
                "squad_snapshots",
            )
        ],
    )
    repository.commit(
        _commit(
            target_type="team",
            target_key="team-current",
            entity_id="1",
            content_hash="2" * 64,
        ),
        [
            TableRows(
                "fotmob_squad_snapshots",
                [
                    {"team_id": "1", "member_type": "player", "member_id": "21"},
                    {"team_id": "1", "member_type": "player", "member_id": "21"},
                    {"team_id": "1", "member_type": "coach", "member_id": "22"},
                    {"team_id": "1", "member_type": "player", "member_id": "bad"},
                    {"team_id": "1", "member_type": "player", "member_id": "-1"},
                ],
                "squad_snapshots",
            )
        ],
    )
    repository.commit(
        _commit(
            target_type="team",
            target_key="team-two",
            entity_id="2",
            content_hash="3" * 64,
        ),
        [
            TableRows(
                "fotmob_squad_snapshots",
                [
                    {"team_id": "2", "member_type": "player", "member_id": "40"},
                    {"team_id": "2", "member_type": "player", "member_id": "20"},
                ],
                "squad_snapshots",
            )
        ],
    )
    repository.commit(
        _commit(
            target_type="player",
            target_key="player-existing",
            entity_id="20",
            content_hash="4" * 64,
        ),
        [
            TableRows(
                "fotmob_player_snapshots",
                [{"player_id": "20"}],
                "player_snapshots",
            )
        ],
    )

    assert repository.missing_current_squad_player_ids(1) == [21]
    assert repository.missing_current_squad_player_ids(10) == [21, 40]


def test_catalog_absence_logic_ignores_uncommitted_physical_snapshots():
    writer = CatalogSnapshotWriter()
    repository = FotMobRepository(writer=writer)

    assert repository.previous_catalog_snapshots() == []

    sql = writer.trino.sql[0]
    assert "target_type = 'all_leagues'" in sql
    assert "status IN ('success', 'not_modified')" in sql
    assert "attempts > 0" in sql
    assert "COALESCE(stale, FALSE) = FALSE" in sql
    assert "m.batch_id = c._target_batch_id" in sql
    # Trino forbids table-qualified references to a JOIN..USING column: the
    # coalesced column exists only unqualified (COLUMN_NOT_FOUND otherwise).
    assert "c.discovery_run_id" not in sql
    assert "USING (discovery_run_id)" in sql


def test_memory_catalog_history_ignores_offline_replay_observation():
    repository = MemoryFotMobRepository()
    repository.tables["fotmob_competitions"] = [
        {
            "competition_id": "47",
            "discovery_run_id": "live-run",
            "is_tombstoned": False,
        },
        {
            "competition_id": "99",
            "discovery_run_id": "live-run",
            "is_tombstoned": False,
        },
        {
            "competition_id": "47",
            "discovery_run_id": "replay-run",
            "is_tombstoned": False,
        },
    ]
    repository.commits.append(
        _commit(
            run_id="replay-run",
            target_type="all_leagues",
            target_key="catalog",
            attempts=0,
        )
    )

    assert repository.previous_catalog_snapshots() == [{47, 99}]


def test_batched_commits_write_one_iceberg_commit_per_table_not_per_target():
    # One commit per target left the manifest with a single-row data file per
    # target (production: 4.3k files -> 9.5 s per one-row insert). Buffering
    # collapses N targets into one commit per table.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=3)

    for index in range(3):
        repository.commit(
            _commit(
                target_key=f"https://example/{index}",
                content_hash=str(index) * 64,
            ),
            [
                TableRows(
                    "fotmob_matches",
                    [
                        {
                            "competition_id": "289",
                            "source_season_key": "2017/2019",
                            "match_id": str(index),
                        }
                    ],
                    "matches",
                    ("competition_id", "source_season_key"),
                )
            ],
        )
        if index < 2:
            assert writer.calls == [], "buffered targets must not write early"

    assert [call[1]["table"] for call in writer.calls] == [
        "fotmob_matches",
        "fotmob_ingest_manifest",
    ]
    assert len(writer.calls[0][0]) == 3
    assert len(writer.calls[1][0]) == 3


def test_flush_writes_rows_before_manifest_so_a_crash_only_loses_visibility():
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(
        _commit(),
        [
            TableRows(
                "fotmob_matches",
                [{"competition_id": "289", "source_season_key": "2017/2019"}],
                "matches",
                ("competition_id", "source_season_key"),
            )
        ],
    )
    assert writer.calls == []

    paths = repository.flush()

    assert paths == [
        "iceberg.bronze.fotmob_matches",
        "iceberg.bronze.fotmob_ingest_manifest",
    ]
    assert [call[1]["table"] for call in writer.calls][-1] == "fotmob_ingest_manifest"
    assert repository.flush() == [], "an empty buffer must not commit"


class ReconcileTrino:
    def __init__(self, writer):
        self.writer = writer
        self.queries = []

    def table_exists(self, schema, table):
        return bool(self.writer.rows.get(table))

    def get_table_columns(self, schema, table):
        return {column: "" for row in self.writer.rows.get(table, []) for column in row}

    def _execute(self, sql):
        # DDL of `ensure_schema`: recorded, never a source of rows.
        self.queries.append(sql)
        return None

    def execute_query(self, sql):
        self.queries.append(sql)
        marker = "FROM iceberg.bronze."
        table = sql.split(marker, 1)[1].split()[0]
        if table == "fotmob_ingest_manifest" and "SELECT run_id, batch_id" in sql:
            # Ветка отпечатков манифеста опознаётся по таблице и форме SELECT, а
            # список колонок читается из самого запроса: раньше ключом ветки был
            # точный префикс колонок, и любое его расширение молча уводило
            # тесты в ветку счётчиков (#1255).
            columns = [
                column.strip()
                for column in sql.split("SELECT", 1)[1].split("FROM", 1)[0].split(",")
            ]
            return [
                tuple(row.get(column) for column in columns)
                for row in self.writer.rows.get(table, [])
            ]
        if 'SELECT "_target_batch_id"' in sql:
            expressions = sql.split("SELECT", 1)[1].split("FROM", 1)[0].split(",")
            columns = [expression.rsplit(" AS ", 1)[-1].strip().strip('"') for expression in expressions]
            return [tuple(row.get(column) for column in columns)
                    for row in self.writer.rows.get(table, [])]
        if "SELECT DISTINCT" in sql:
            successes = {row["batch_id"] for row in self.writer.rows.get("fotmob_ingest_manifest", [])
                         if row["status"] in {"success", "not_modified"}}
            return [(row.get("json_path"), row.get("disposition"))
                    for row in self.writer.rows.get(table, [])
                    if row.get("_target_batch_id") in successes]
        batch_column = "_target_batch_id" if "_target_batch_id" in sql else "batch_id"
        counts = {}
        for row in self.writer.rows.get(table, []):
            batch_id = str(row[batch_column])
            counts[batch_id] = counts.get(batch_id, 0) + 1
        return sorted(counts.items())


class ReconcileWriter(RecordingWriter):
    def __init__(self, fail_after_commit=None):
        super().__init__()
        self.rows = {}
        self.fail_after_commit = fail_after_commit
        self.trino = ReconcileTrino(self)

    def _get_trino_manager(self):
        return self.trino

    def write_dataframe(self, df, **kwargs):
        table = kwargs["table"]
        self.calls.append((df.copy(), dict(kwargs)))
        delete_filter = kwargs.get("delete_filter")
        if delete_filter:
            # Тот же DELETE перед INSERT, что делает Trino-писатель (#1311).
            prefix, _, values = delete_filter.partition(" IN (")
            assert prefix == "_target_batch_id", delete_filter
            deleted = {
                value.strip().strip("'") for value in values.rstrip(")").split(",")
            }
            self.rows[table] = [
                row
                for row in self.rows.get(table, [])
                if str(row.get("_target_batch_id")) not in deleted
            ]
        merge_keys = kwargs.get("merge_keys")
        if merge_keys:
            assert not delete_filter
            incoming = df.to_dict("records")
            keys = {tuple(row[key] for key in merge_keys) for row in incoming}
            self.rows[table] = [
                row for row in self.rows.get(table, [])
                if tuple(row[key] for key in merge_keys) not in keys
            ]
        self.rows.setdefault(table, []).extend(df.to_dict("records"))
        if self.fail_after_commit == table:
            self.fail_after_commit = None
            raise RuntimeError("lost writer response after Iceberg commit")
        return f"iceberg.{kwargs['database']}.{table}"


def test_restart_reconciles_already_committed_target_batch_without_duplicate_rows():
    writer = ReconcileWriter(fail_after_commit="fotmob_matches")
    commit = _commit()
    dataset = TableRows(
        "fotmob_matches",
        [
            {
                "competition_id": "289",
                "source_season_key": "2017/2019",
                "match_id": "1",
            }
        ],
        "matches",
        ("competition_id", "source_season_key"),
    )
    first = FotMobRepository(writer=writer, batch_size=50)
    first.commit(commit, [dataset])
    with pytest.raises(RuntimeError, match="lost writer response"):
        first.flush()

    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(commit, [dataset])
    restarted.flush()

    assert len(writer.rows["fotmob_matches"]) == 1
    assert len(writer.rows["fotmob_ingest_manifest"]) == 1
    assert any('SELECT "_target_batch_id"' in query for query in writer.trino.queries)


def test_restart_fails_closed_on_partial_or_duplicate_target_batch_count():
    writer = ReconcileWriter()
    commit = _commit()
    writer.rows["fotmob_matches"] = [
        {"_target_batch_id": commit.batch_id},
        {"_target_batch_id": commit.batch_id},
    ]
    # Пачка подтверждена журналом: расхождение счёта — настоящая порча, а не
    # обломок прерванной записи (#1311).
    writer.rows["fotmob_ingest_manifest"] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        commit,
        [
            TableRows(
                "fotmob_matches",
                [
                    {
                        "competition_id": "289",
                        "source_season_key": "2017/2019",
                        "match_id": "1",
                    }
                ],
                "matches",
                ("competition_id", "source_season_key"),
            )
        ],
    )

    with pytest.raises(RuntimeError, match="expected either 0 or 1"):
        repository.flush()


def _inventory_dataset(json_paths):
    return TableRows(
        "fotmob_field_inventory",
        [_inventory_row(json_path) for json_path in json_paths],
        "field_inventory",
        ("target_type",),
    )


def test_1291_published_inventory_accepts_reclassified_paths_without_deleting_old_rows():
    writer = ReconcileWriter()
    commit = _commit()
    old = {**_inventory_row('content.stats'), '_target_batch_id': commit.batch_id}
    writer.rows['fotmob_field_inventory'] = [old.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    reclassified = {**_inventory_row('content.stats'), 'disposition': 'raw_only'}
    dataset = TableRows('fotmob_field_inventory', [reclassified, _inventory_row('content.new')], 'field_inventory')
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [dataset])
    repository.flush()
    stored = writer.rows['fotmob_field_inventory']
    assert old in stored
    assert {(row['json_path'], row['disposition']) for row in stored} == {
        ('content.stats', 'typed'), ('content.stats', 'raw_only'), ('content.new', 'typed'),
    }
    assert all(not kwargs.get('delete_filter') for _, kwargs in writer.calls)
    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(commit, [dataset])
    restarted.flush()
    assert len(writer.rows['fotmob_field_inventory']) == 3


def test_1291_inventory_retry_after_append_lost_response_does_not_duplicate_keys():
    writer = ReconcileWriter(fail_after_commit='fotmob_field_inventory')
    commit = _commit()
    old = {**_inventory_row('content.old'), '_target_batch_id': commit.batch_id}
    writer.rows['fotmob_field_inventory'] = [old.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_inventory_dataset(['content.old', 'content.new'])])
    with pytest.raises(RuntimeError, match='lost writer response'):
        repository.flush()
    repository.flush()
    assert len(writer.rows['fotmob_field_inventory']) == 2
    assert old in writer.rows['fotmob_field_inventory']


def test_1291_duplicate_published_inventory_key_still_fails_closed():
    writer = ReconcileWriter()
    commit = _commit()
    old = {**_inventory_row('content.old'), '_target_batch_id': commit.batch_id}
    writer.rows['fotmob_field_inventory'] = [old.copy(), old.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_inventory_dataset(['content.new'])])
    with pytest.raises(RuntimeError, match='matching row identity'):
        repository.flush()
    assert writer.rows['fotmob_field_inventory'] == [old, old]


def test_1291_inventory_reconciles_partially_landed_append_without_rewriting_keys():
    writer = ReconcileWriter()
    commit = _commit()
    old = {**_inventory_row('content.old'), '_target_batch_id': commit.batch_id}
    writer.rows['fotmob_field_inventory'] = [old.copy()]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_inventory_dataset(['content.old', 'content.new', 'content.more'])])
    landed = {**_inventory_row('content.new'), '_target_batch_id': commit.batch_id}
    writer.rows['fotmob_field_inventory'].append(landed.copy())
    repository.flush()
    assert len(writer.rows['fotmob_field_inventory']) == 3
    assert old in writer.rows['fotmob_field_inventory'] and landed in writer.rows['fotmob_field_inventory']
    inventory_writes = [frame for frame, kwargs in writer.calls if kwargs['table'] == 'fotmob_field_inventory']
    assert len(inventory_writes) == 1
    assert inventory_writes[0]['json_path'].tolist() == ['content.more']


def test_orphan_batch_without_manifest_row_is_overwritten():
    # Боевая волна 20.09 (#1311): в fotmob_field_inventory с 16.09 лежали 172
    # строки одного матча без строки в манифесте, и сверка роняла всю волну.
    # Незавершённая пачка — обломок прерванной записи: её переписывают.
    writer = ReconcileWriter()
    commit = _commit(target_key="https://example/m/orphan")
    writer.rows["fotmob_field_inventory"] = [
        {"_target_batch_id": commit.batch_id, "json_path": f"content.f{index}"}
        for index in range(3)
    ]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        commit,
        [_inventory_dataset([f"content.f{index}" for index in range(5)])],
    )

    repository.flush()

    stored = writer.rows["fotmob_field_inventory"]
    assert len(stored) == 5, "обломок обязан быть стёрт, а не смешан с пачкой"
    assert {row["json_path"] for row in stored} == {
        f"content.f{index}" for index in range(5)
    }
    assert all(str(row["_target_batch_id"]) == commit.batch_id for row in stored)
    assert [row["batch_id"] for row in writer.rows["fotmob_ingest_manifest"]] == [
        commit.batch_id
    ]


def test_2302_pre_fix_momentum_mask_orphan_is_rewritten_not_merged():
    # #2302: обломок прерванной записи мог остаться от старого представления
    # парсера — маска ещё объявляла momentum доступной, а momentum_json лёг в
    # колонку legacy-представлением (голый False, BOOLEAN). Новый парсинг тех
    # же байтов даёт тот же детерминированный batch с другой маской: сверка
    # обязана увидеть разные строки, стереть обломок и записать новые, а не
    # упасть и не смешать два представления одной пачки.
    writer = ReconcileWriter()
    commit = _commit(
        target_type="match", target_key="https://example/m/2302",
        entity_id="100",
    )
    pre_fix_mask = json.dumps(
        {"matchFacts": True, "momentum": True}, sort_keys=True, separators=(",", ":")
    )
    writer.rows["fotmob_match_payloads"] = [{
        "_target_batch_id": commit.batch_id,
        "competition_id": "47",
        "source_season_key": "2025/2026",
        "match_id": "100",
        "available_sections_json": pre_fix_mask,
        "momentum_json": False,
    }]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        commit,
        [TableRows(
            "fotmob_match_payloads",
            normalize_rows([{
                "competition_id": "47",
                "source_season_key": "2025/2026",
                "match_id": "100",
                "available_sections_json": {"matchFacts": True, "momentum": False},
                "momentum_json": False,
            }]),
            "match_payloads",
        )],
    )

    repository.flush()

    stored = writer.rows["fotmob_match_payloads"]
    assert len(stored) == 1, "обломок обязан быть стёрт, а не дополнен"
    assert json.loads(stored[0]["available_sections_json"])["momentum"] is False
    assert stored[0]["momentum_json"] == "false"
    assert [row["batch_id"] for row in writer.rows["fotmob_ingest_manifest"]] == [
        commit.batch_id
    ]


def test_confirmed_batch_with_mismatched_count_still_fails_closed():
    # Зеркало предыдущего теста: строка в манифесте есть, значит пачка была
    # завершена, и другое число строк — настоящая порча, а не обломок.
    writer = ReconcileWriter()
    commit = _commit(target_key="https://example/m/confirmed")
    writer.rows["fotmob_field_inventory"] = [
        {"_target_batch_id": commit.batch_id, "json_path": f"content.f{index}"}
        for index in range(3)
    ]
    writer.rows["fotmob_ingest_manifest"] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        commit,
        [_inventory_dataset([f"content.f{index}" for index in range(5)])],
    )

    with pytest.raises(
        RuntimeError, match="has 3 stored rows; expected either 0 or 5"
    ):
        repository.flush()

    assert len(writer.rows["fotmob_field_inventory"]) == 3


def test_orphan_mark_does_not_outlive_a_failed_flush_attempt():
    # Разрешение стереть обломок живёт одну попытку: между упавшим flush и
    # следующим чужой писатель (юнит кампании истории) дописывает ту самую
    # пачку до конца и заводит ей строку манифеста. Устаревшая метка стёрла бы
    # уже подтверждённые строки при следующей записи этой таблицы (#1311).
    writer = ReconcileWriter(fail_after_commit="fotmob_matches")
    orphan = _commit(target_key="https://example/m/orphan")
    later = _commit(target_key="https://example/m/later")
    writer.rows["fotmob_field_inventory"] = [
        {**_inventory_row(f"content.f{index}"), "_target_batch_id": orphan.batch_id}
        for index in range(3)
    ]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        orphan,
        [
            TableRows(
                "fotmob_matches",
                [
                    {
                        "competition_id": "289",
                        "source_season_key": "2017/2019",
                        "match_id": "1",
                    }
                ],
                "matches",
                ("competition_id", "source_season_key"),
            ),
            _inventory_dataset([f"content.f{index}" for index in range(5)]),
        ],
    )
    with pytest.raises(RuntimeError, match="lost writer response"):
        repository.flush()

    # Чужой писатель довёл пачку до конца: 5 строк и строка манифеста.
    writer.rows["fotmob_field_inventory"] = [
        {**_inventory_row(f"content.f{index}"), "_target_batch_id": orphan.batch_id}
        for index in range(5)
    ]
    writer.rows.setdefault("fotmob_ingest_manifest", []).append(orphan.manifest_row())

    repository.commit(
        later,
        [_inventory_dataset([f"content.g{index}" for index in range(2)])],
    )
    repository.flush()

    counts = {}
    for row in writer.rows["fotmob_field_inventory"]:
        batch_id = str(row["_target_batch_id"])
        counts[batch_id] = counts.get(batch_id, 0) + 1
    assert counts == {orphan.batch_id: 5, later.batch_id: 2}


def test_prior_failure_manifest_cannot_swallow_later_success_with_same_batch_id():
    writer = ReconcileWriter()
    failure = _commit(status=ManifestStatus.SCHEMA_DRIFT)
    success = _commit(status=ManifestStatus.SUCCESS)
    assert failure.batch_id == success.batch_id
    writer.rows["fotmob_ingest_manifest"] = [failure.manifest_row()]
    dataset = TableRows(
        "fotmob_matches",
        [
            {
                "competition_id": "289",
                "source_season_key": "2017/2019",
                "match_id": "1",
            }
        ],
        "matches",
        ("competition_id", "source_season_key"),
    )

    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(success, [dataset])
    repository.flush()

    assert [row["status"] for row in writer.rows["fotmob_ingest_manifest"]] == [
        "schema_drift",
        "success",
    ]
    assert len(writer.rows["fotmob_matches"]) == 1

    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(success, [dataset])
    restarted.flush()

    assert len(writer.rows["fotmob_ingest_manifest"]) == 2
    assert len(writer.rows["fotmob_matches"]) == 1


def test_restart_reconciles_semantically_identical_manifest_after_lost_response():
    writer = ReconcileWriter(fail_after_commit="fotmob_ingest_manifest")
    commit = _commit()
    first = FotMobRepository(writer=writer, batch_size=50)
    first.commit(commit)
    with pytest.raises(RuntimeError, match="lost writer response"):
        first.flush()

    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(commit)
    restarted.flush()

    assert len(writer.rows["fotmob_ingest_manifest"]) == 1


def test_later_run_appends_fresh_observation_for_unchanged_content():
    writer = ReconcileWriter()
    previous = _commit(
        run_id="daily-old",
        completed_at=datetime(2026, 7, 1, 14, 0),
    )
    current = _commit(
        run_id="daily-new",
        status=ManifestStatus.NOT_MODIFIED,
        fetched_at=datetime(2026, 7, 1, 13, 55),
        completed_at=datetime(2026, 7, 8, 14, 0),
    )
    assert previous.batch_id == current.batch_id
    writer.rows["fotmob_ingest_manifest"] = [previous.manifest_row()]

    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(current)
    repository.flush()

    rows = writer.rows["fotmob_ingest_manifest"]
    assert len(rows) == 2
    assert [row["run_id"] for row in rows] == ["daily-old", "daily-new"]
    assert rows[-1]["status"] == "not_modified"
    assert rows[-1]["completed_at"] == datetime(2026, 7, 8, 14, 0)


def test_restart_fails_closed_on_duplicate_exact_manifest_semantics():
    writer = ReconcileWriter()
    commit = _commit()
    row = commit.manifest_row()
    writer.rows["fotmob_ingest_manifest"] = [dict(row), dict(row)]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit)

    with pytest.raises(RuntimeError, match="has 2 stored rows; expected either 0 or 1") as excinfo:
        repository.flush()

    # Настоящая половинная пачка обязана нести путь ремонта: кто писал, какую
    # цель, в каком скоупе и каким запросом это посмотреть (#1255).
    message = str(excinfo.value)
    assert f"run_id={commit.run_id}" in message
    assert commit.batch_id in message
    assert f"target_key={commit.target_key}" in message
    assert "competition_id=289" in message
    assert "source_season_key=2017/2019" in message
    assert "has 2 stored rows" in message
    assert (
        "SELECT run_id, target_type, entity_id, competition_id, "
        "source_season_key, status FROM iceberg.bronze.fotmob_ingest_manifest "
        f"WHERE batch_id='{commit.batch_id}'"
    ) in message


def _global_team_commit(**overrides):
    # Глобальная цель: скоуп в target_key не входит, observation_id пуст —
    # значит batch_id у наблюдений разных скоупов один и тот же.
    values = {
        "target_type": "team",
        "target_key": "https://www.fotmob.com/api/data/teams?id=1",
        "entity_id": "1",
        "status": ManifestStatus.EXCLUDED,
        "source_season_key": "2026",
    }
    values.update(overrides)
    return _commit(**values)


def test_same_global_target_observed_in_two_scopes_does_not_redden_the_wave():
    # Боевая волна 7ab3af4c (04.09): та же команда, недоступная в трёх скоупах
    # одного рана, давала один отпечаток — сверка падала «1 stored rows;
    # expected either 0 or 2» при целой таблице, а 663 строки остались сиротами.
    writer = ReconcileWriter()
    early = _global_team_commit(competition_id="9067")
    writer.rows["fotmob_ingest_manifest"] = [early.manifest_row()]

    repository = FotMobRepository(writer=writer, batch_size=50)
    first = _global_team_commit(competition_id="8983")
    second = _global_team_commit(competition_id="8984")
    assert first.batch_id == second.batch_id == early.batch_id
    repository.commit(first)
    repository.commit(second)

    repository.flush()

    rows = writer.rows["fotmob_ingest_manifest"]
    assert len(rows) == 3
    assert [row["competition_id"] for row in rows] == ["9067", "8983", "8984"]


def test_exact_duplicate_manifest_row_in_buffer_self_heals():
    # Тот же скоуп, наблюдённый дважды за ран, — повтор, а не половинная пачка:
    # буфер схлопывается, лежащая строка подтверждает наблюдение, волна жива.
    writer = ReconcileWriter()
    commit = _global_team_commit(competition_id="8983")
    writer.rows["fotmob_ingest_manifest"] = [commit.manifest_row()]

    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit)
    repository.commit(commit)

    repository.flush()

    assert len(writer.rows["fotmob_ingest_manifest"]) == 1


def test_buffered_manifest_answers_this_runs_incremental_reads():
    # The planner reads back what the run just committed (batch reuse, entity
    # freshness). A buffered commit is invisible to Trino, so it must be
    # served from the buffer or the run re-fetches and re-writes the target.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)
    commit = _commit(target_type="team", entity_id="8650")

    repository.commit(commit)

    assert repository.latest_success(commit.target_key)["batch_id"] == commit.batch_id
    assert repository.latest_entity_success("team", 8650)["batch_id"] == commit.batch_id
    assert repository.latest_entity_success("team", 999) is None


def test_buffered_squad_rows_still_feed_the_player_fan_out():
    writer = ViewWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(
        _commit(target_type="team", entity_id="1"),
        [
            TableRows(
                "fotmob_squad_snapshots",
                [
                    {"team_id": "1", "member_type": "player", "member_id": "20"},
                    {"team_id": "1", "member_type": "coach", "member_id": "99"},
                    {"team_id": "2", "member_type": "player", "member_id": "31"},
                ],
                "squad_snapshots",
            )
        ],
    )

    assert repository.current_squad_player_ids(1) == {20}
    assert repository.current_squad_player_ids(2) == {31}


def test_record_stays_callable_when_the_commit_is_buffered():
    repository = FotMobRepository(writer=RecordingWriter(), batch_size=10)

    assert repository.record(_commit(status=ManifestStatus.NOT_AVAILABLE)) == ""


class PreloadTrino:
    """Counts manifest reads: the whole point of the index is that there are none."""

    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def table_exists(self, schema, table):
        return True

    def get_table_columns(self, schema, table):
        return []

    def execute_query(self, sql):
        self.queries.append(sql)
        return self.rows

    def _execute(self, sql):
        self.queries.append(sql)


class PreloadWriter(RecordingWriter):
    def __init__(self, rows):
        super().__init__()
        self.trino = PreloadTrino(rows)

    def _get_trino_manager(self):
        return self.trino


def _manifest_row(
    target_key,
    batch_id,
    target_type="match",
    entity_id=None,
    completed="2026-07-10 00:00:00",
    parser_version=PARSER_VERSION,
    status="success",
    stale=False,
):
    return (
        target_key,
        batch_id,
        "c" * 64,
        "file:///raw/x.gz",
        parser_version,
        status,
        stale,
        completed,
        completed,
        "{}",
        "{}",
        None,
        target_type,
        entity_id,
    )


def test_preloaded_manifest_answers_every_target_read_without_a_query():
    # Incremental planning asked Trino once per target (678 of ~1900 queries
    # per 40 min in production). One preload replaces all of them.
    writer = PreloadWriter(
        [
            _manifest_row("https://example/match/1", "fm1-a"),
            _manifest_row("https://example/player/9", "fm1-b", "player", "9"),
        ]
    )
    repository = FotMobRepository(writer=writer)

    assert repository.preload_manifest_index() == 2
    queries_after_preload = len(writer.trino.queries)

    assert repository.latest_success("https://example/match/1")["batch_id"] == "fm1-a"
    assert repository.latest_entity_success("player", 9)["batch_id"] == "fm1-b"
    # A miss is authoritative: the index holds every committed target.
    assert repository.latest_success("https://example/match/404") is None
    assert repository.latest_entity_success("player", 404) is None
    assert len(writer.trino.queries) == queries_after_preload


def test_manifest_reads_carry_the_stale_replay_flag():
    # Реплей сырья коммитится как success со свежим completed_at: без этого
    # признака порог свежести примет его за подтверждение источника и заморозит
    # цель на весь TTL.
    writer = PreloadWriter(
        [
            _manifest_row("https://example/match/1", "fm1-a", stale=True),
            _manifest_row(
                "https://example/player/9", "fm1-b", "player", "9", stale=True
            ),
        ]
    )
    repository = FotMobRepository(writer=writer)

    repository.preload_manifest_index()

    assert repository.latest_success("https://example/match/1")["stale"] is True
    assert repository.latest_entity_success("player", 9)["stale"] is True


def test_v1_manifest_rows_are_ineligible_for_v2_skip_state():
    writer = PreloadWriter(
        [
            _manifest_row(
                "https://example/match/1",
                "fm1-old",
                parser_version="fotmob-native-v1",
            )
        ]
    )
    repository = FotMobRepository(writer=writer)

    assert repository.preload_manifest_index() == 0
    assert repository.latest_success("https://example/match/1") is None
    assert f"parser_version = '{PARSER_VERSION}'" in writer.trino.queries[0]


def test_preload_keeps_v1_raw_target_as_offline_replay_fallback():
    target_key = "a" * 64
    writer = PreloadWriter(
        [
            _manifest_row(
                target_key,
                "fm1-old",
                target_type="player",
                entity_id="9",
                parser_version=LEGACY_PARSER_VERSION,
            )
        ]
    )
    repository = FotMobRepository(writer=writer)

    repository.preload_manifest_index()

    raw = repository.latest_entity_raw_target("player", 9)
    assert raw is not None
    assert raw["target_key"] == target_key
    assert raw["parser_version"] == LEGACY_PARSER_VERSION


def test_preload_keeps_v1_raw_bearing_not_available_for_offline_replay():
    target_key = "e" * 64
    writer = PreloadWriter(
        [
            _manifest_row(
                target_key,
                "fm1-null-player",
                target_type="player",
                entity_id="2090857",
                parser_version=LEGACY_PARSER_VERSION,
                status=ManifestStatus.NOT_AVAILABLE.value,
            )
        ]
    )
    repository = FotMobRepository(writer=writer)

    repository.preload_manifest_index()

    raw = repository.latest_entity_raw_target("player", 2090857)
    assert raw is not None
    assert raw["target_key"] == target_key
    assert raw["status"] == ManifestStatus.NOT_AVAILABLE.value


def test_preload_builds_exact_run_index_without_per_target_queries():
    target_key = "b" * 64
    writer = PreloadWriter([_manifest_row(target_key, "fm1-current", "player", "9")])
    repository = FotMobRepository(writer=writer)

    repository.preload_manifest_index(run_id="current-generation")
    queries_after_preload = len(writer.trino.queries)

    assert (
        repository.latest_success(target_key, run_id="current-generation")["batch_id"]
        == "fm1-current"
    )
    assert (
        repository.latest_entity_success("player", 9, run_id="current-generation")[
            "batch_id"
        ]
        == "fm1-current"
    )
    assert len(writer.trino.queries) == queries_after_preload
    assert "run_id = 'current-generation'" in writer.trino.queries[1]


def test_a_flushed_commit_stays_visible_to_later_reads():
    # The pending buffer is cleared on flush; without folding it into the index
    # a target this run just ingested would look absent and be refetched.
    writer = PreloadWriter([])
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.preload_manifest_index()
    commit = _commit(target_type="team", entity_id="8650")

    repository.commit(commit)
    repository.flush()

    assert repository.latest_success(commit.target_key)["batch_id"] == commit.batch_id
    assert repository.latest_entity_success("team", 8650)["batch_id"] == commit.batch_id


def test_entity_index_keeps_the_newest_target_key_of_one_entity():
    # A rotating Next.js build id gives one player several target keys.
    writer = PreloadWriter(
        [
            _manifest_row(
                "https://example/build-old/p9",
                "fm1-old",
                "player",
                "9",
                "2026-07-01 00:00:00",
            ),
            _manifest_row(
                "https://example/build-new/p9",
                "fm1-new",
                "player",
                "9",
                "2026-07-09 00:00:00",
            ),
        ]
    )
    repository = FotMobRepository(writer=writer)
    repository.preload_manifest_index()

    assert repository.latest_entity_success("player", "9")["batch_id"] == "fm1-new"


class PreloadRowsTrino:
    """Answers each preload query with its own row set, as Trino does."""

    def __init__(self, manifest_rows, raw_rows, attempt_rows, match_rows=()):
        self.row_sets = (manifest_rows, raw_rows, attempt_rows)
        # Rows of the lazy match-source query: 13 values, target_type last.
        self.match_rows = list(match_rows)
        self.queries = []

    def table_exists(self, schema, table):
        return True

    def execute_query(self, sql):
        compact = " ".join(sql.split())
        self.queries.append(compact)
        if "WHERE target_type = 'match'" in compact:
            return self.match_rows
        if "run_id, target_type, entity_id" in compact:
            return self.row_sets[2]
        if "parser_version IN (" in compact:
            return self.row_sets[1]
        return self.row_sets[0]


class PreloadRowsWriter(RecordingWriter):
    def __init__(self, manifest_rows, raw_rows, attempt_rows, match_rows=()):
        super().__init__()
        self.trino = PreloadRowsTrino(manifest_rows, raw_rows, attempt_rows, match_rows)

    def _get_trino_manager(self):
        return self.trino


def _attempt_row(target_key, batch_id, run_id, target_type="player", entity_id="9", **options):
    """The newest attempt of one entity in the shape Trino returns it."""
    row = _manifest_row(target_key, batch_id, target_type, entity_id, **options)
    return (*row[:12], run_id, target_type, entity_id)


def test_preload_shares_one_view_between_the_four_indexes():
    # Production kept three dicts per target, 5.5 KB: the manifest, raw and
    # attempt indexes each copied the same manifest row (#2518).
    player = _manifest_row("b" * 64, "fm1-b", "player", "9")
    match = _manifest_row("https://example/match/1", "fm1-a")
    writer = PreloadRowsWriter(
        [player, match], [player], [_attempt_row("b" * 64, "fm1-b", "run-1")]
    )
    repository = FotMobRepository(writer=writer)

    assert repository.preload_manifest_index() == 2

    shared = repository._entity_index[("player", "9")]
    assert repository._manifest_index["b" * 64] is shared
    assert repository._raw_entity_index[("player", "9")] is shared
    assert repository._attempt_entity_index[("player", "9")] is shared
    assert shared["run_id"] == "run-1"
    # Readers still get their own copies and the answers the rows give.
    attempt = repository.latest_entity_attempt("player", 9)
    assert attempt is not shared
    assert (attempt["batch_id"], attempt["run_id"]) == ("fm1-b", "run-1")
    assert repository.latest_entity_success("player", 9)["batch_id"] == "fm1-b"
    assert repository.latest_entity_raw_target("player", 9)["batch_id"] == "fm1-b"
    # A target without an entity belongs to the manifest index only.
    assert ("match", "None") not in repository._raw_entity_index
    assert ("match", "None") not in repository._attempt_entity_index


def test_preload_keeps_a_private_view_for_a_row_that_differs():
    # A failed attempt and a v1 row are not in the manifest index: each keeps
    # a dict of its own, and nothing is written into the shared success.
    success = _manifest_row("b" * 64, "fm1-ok", "player", "9")
    legacy = _manifest_row(
        "a" * 64, "fm1-old", "player", "7", parser_version=LEGACY_PARSER_VERSION
    )
    failed = _attempt_row(
        "b" * 64, "fm1-fail", "run-2", status="retryable_failure", completed="2026-07-11 00:00:00"
    )
    writer = PreloadRowsWriter([success], [success, legacy], [failed])
    repository = FotMobRepository(writer=writer)

    repository.preload_manifest_index()

    published = repository._entity_index[("player", "9")]
    assert "run_id" not in published
    assert repository._raw_entity_index[("player", "9")] is published
    attempt = repository._attempt_entity_index[("player", "9")]
    assert attempt is not published
    assert (attempt["status"], attempt["batch_id"], attempt["run_id"]) == (
        "retryable_failure", "fm1-fail", "run-2",
    )
    old = repository._raw_entity_index[("player", "7")]
    assert old["parser_version"] == LEGACY_PARSER_VERSION
    assert repository.latest_entity_attempt("player", 9)["status"] == "retryable_failure"
    assert repository.latest_entity_success("player", 9)["batch_id"] == "fm1-ok"
    assert (
        repository.latest_entity_raw_target("player", 7)["parser_version"]
        == LEGACY_PARSER_VERSION
    )


def test_a_flushed_commit_is_indexed_once():
    # The commit path built a second dict for the raw index and a copy for
    # every other index (#2518).
    writer = PreloadWriter([])
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.preload_manifest_index()
    commit = _commit(target_type="team", entity_id="8650")

    repository.commit(commit)
    repository.flush()

    view = repository._manifest_index[commit.target_key]
    assert repository._entity_index[("team", "8650")] is view
    assert repository._raw_entity_index[("team", "8650")] is view
    assert repository._attempt_entity_index[("team", "8650")] is view
    assert repository.latest_entity_attempt("team", 8650)["batch_id"] == commit.batch_id


def test_an_older_commit_does_not_replace_the_newer_indexed_row():
    # Sharing dicts must not change the choice: the newer observation wins.
    repository = FotMobRepository(writer=PreloadWriter([]))
    repository.preload_manifest_index()
    target_key = "c" * 64

    def committed(batch_id, completed_at):
        repository._index_committed(
            {
                "target_key": target_key,
                "batch_id": batch_id,
                "content_hash": "d" * 64,
                "raw_uri": "file:///raw/x.gz",
                "parser_version": PARSER_VERSION,
                "status": "success",
                "stale": False,
                "fetched_at": completed_at,
                "completed_at": completed_at,
                "actual_counts_json": "{}",
                "capabilities_json": "{}",
                "target_type": "match",
                "entity_id": "42",
                "run_id": "run-1",
            }
        )

    committed("fm-new", "2026-07-20 00:00:00")
    committed("fm-old", "2026-07-01 00:00:00")

    view = repository._manifest_index[target_key]
    assert view["batch_id"] == "fm-new"
    assert repository._entity_index[("match", "42")] is view
    assert repository._raw_entity_index[("match", "42")] is view
    # The attempt journal is ordered by completion time alone.
    assert repository._attempt_entity_index[("match", "42")]["batch_id"] == "fm-new"


def _lazy_match_row(target_key, batch_id, **options):
    """One row of the lazy match-source query: the read columns and target_type."""
    return _manifest_row(target_key, batch_id, **options)[:13]


def test_lazy_match_source_index_shares_the_preloaded_view():
    # Every collected match got a second full dict in the lazy index although
    # the preload already held the same observation (#2548).
    columns = (*FotMobRepository._READ_COLUMNS, "target_type")
    first = _manifest_row("https://example/match/1", "fm1-a")
    second = _manifest_row(
        "https://example/match/2", "fm1-b", completed="2026-07-12 00:00:00"
    )
    # The attempt rows make the preload store run_id on the shared views.
    attempts = [
        _attempt_row(row[0], row[1], f"run-{index}", "match", str(1000 + index))
        for index, row in enumerate((first, second))
    ]
    writer = PreloadRowsWriter(
        [first, second], [first, second], attempts, [first[:13], second[:13]]
    )
    repository = FotMobRepository(writer=writer)
    repository.preload_manifest_index()

    found = repository.latest_match_source("https://example/match/1")

    assert repository._match_source_index["https://example/match/1"] is (
        repository._manifest_index["https://example/match/1"]
    )
    assert repository._match_source_index["https://example/match/2"] is (
        repository._manifest_index["https://example/match/2"]
    )
    # The answer is the row of the query, and never the shared dict itself.
    assert repository._manifest_index["https://example/match/1"]["run_id"] == "run-0"
    assert "run_id" not in found
    assert found == dict(zip(columns, first[:13]))
    assert repository.match_source_shared == 2
    assert found is not repository._manifest_index["https://example/match/1"]
    assert repository.latest_match_source("https://example/match/2")["batch_id"] == "fm1-b"
    assert repository.latest_match_source("https://example/match/3") is None
    # A commit of this wave is still folded in as its own row.
    committed = _manifest_row(
        "https://example/match/1", "fm1-c", completed="2026-07-13 00:00:00"
    )
    repository._index_committed(dict(zip((*columns, "entity_id"), committed[:14])))
    assert repository.latest_match_source("https://example/match/1")["batch_id"] == "fm1-c"


def test_lazy_match_source_index_keeps_its_own_row_when_the_preload_moved_on():
    # The preload keeps the newest row of a target.  When that is not the last
    # successful source observation, the lazy row is not in the preload and
    # keeps a dict of its own.
    published = _manifest_row("https://example/match/1", "fm1-ok")
    unavailable = _manifest_row(
        "https://example/match/1", "fm1-gap", completed="2026-07-12 00:00:00",
        status="not_available",
    )
    writer = PreloadRowsWriter([unavailable], [unavailable], [], [published[:13]])
    repository = FotMobRepository(writer=writer)
    repository.preload_manifest_index()

    found = repository.latest_match_source("https://example/match/1")

    assert found["batch_id"] == "fm1-ok"
    assert found["target_type"] == "match"
    assert repository._match_source_index["https://example/match/1"] is not (
        repository._manifest_index["https://example/match/1"]
    )
    assert repository.match_source_shared == 0
    assert repository._manifest_index["https://example/match/1"]["batch_id"] == "fm1-gap"


def test_lazy_match_source_index_shares_only_the_newest_observation():
    # The lazy query returns every successful observation of a match; the
    # preload holds the newest one.  Older ones are private, the newest one
    # is the shared dict, and the answer is still the newest.
    older = _manifest_row("https://example/match/1", "fm1-old")
    newer = _manifest_row(
        "https://example/match/1", "fm1-new", completed="2026-07-12 00:00:00"
    )
    writer = PreloadRowsWriter([newer], [newer], [], [older[:13], newer[:13]])
    repository = FotMobRepository(writer=writer)
    repository.preload_manifest_index()

    found = repository.latest_match_source("https://example/match/1")

    assert found["batch_id"] == "fm1-new"
    assert found["target_type"] == "match"
    assert repository._match_source_index["https://example/match/1"] is (
        repository._manifest_index["https://example/match/1"]
    )
    assert repository.match_source_shared == 1


def test_lazy_match_source_index_skips_a_row_without_an_observation_time():
    # A success row with no fetched_at and no source_observed_at is not a
    # source observation.  It was never indexed and must neither become the
    # answer nor break the comparison with a real observation of the match.
    timeless = _manifest_row("https://example/match/1", "fm1-x")
    timeless = timeless[:7] + (None,) + timeless[8:]
    timely = _manifest_row(
        "https://example/match/1", "fm1-ok", completed="2026-07-12 00:00:00"
    )
    other = _manifest_row("https://example/match/2", "fm1-y")
    other = other[:7] + (None,) + other[8:]
    writer = PreloadRowsWriter(
        [timely], [timely], [], [timeless[:13], timely[:13], other[:13]]
    )
    repository = FotMobRepository(writer=writer)
    repository.preload_manifest_index()

    found = repository.latest_match_source("https://example/match/1")

    assert found["batch_id"] == "fm1-ok"
    assert repository.latest_match_source("https://example/match/2") is None
    assert repository.match_source_shared == 1


def test_field_inventory_rows_are_deduplicated_across_a_buffered_batch():
    # Inventory rows carry no target identity: every match of a season emits the
    # same (target_type, competition, season, path, disposition) rows. Writing
    # fifty targets' worth staged ~30k rows for ~600 distinct ones, and that one
    # table dominated the run's Trino statements.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=3)

    for index in range(3):
        repository.commit(
            _commit(
                target_key=f"https://example/match/{index}",
                content_hash=str(index) * 64,
            ),
            [
                TableRows(
                    "fotmob_field_inventory",
                    [
                        {
                            "target_type": "match",
                            "competition_id": "47",
                            "source_season_key": "2025/2026",
                            "json_path": "content.stats",
                            "disposition": "typed",
                        },
                        {
                            "target_type": "match",
                            "competition_id": "47",
                            "source_season_key": "2025/2026",
                            "json_path": "content.lineup",
                            "disposition": "typed",
                        },
                    ],
                    "field_inventory",
                    ("target_type",),
                )
            ],
        )

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert len(inventory) == 1
    frame = inventory[0][0]
    assert len(frame) == 2, "three identical targets must not write six rows"
    assert set(frame["json_path"]) == {"content.stats", "content.lineup"}


def test_identical_dataset_submitted_twice_in_a_run_is_written_once_as_one_compact_identity():
    # A target committed twice in one run (a retry, the late pass) brings the same
    # batch: the second dataset is dropped before it reaches the buffer, whatever
    # its row order.  The identity that proves it lives until the run ends, so it
    # keeps the row multiset as one compact signature, not two objects per row.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)
    rows = [
        {"competition_id": "47", "source_season_key": "2025/2026", "match_id": str(index)}
        for index in range(5)
    ]
    partition = ("competition_id", "source_season_key")
    first = _commit(target_key="https://example/m/1", target_type="match", content_hash="b" * 64)
    second = _commit(
        target_key="https://example/m/1", target_type="match", content_hash="b" * 64,
        fetched_at=datetime(2026, 7, 11, 9, 30),
    )
    assert first.batch_id == second.batch_id
    repository.commit(first, [TableRows("fotmob_matches", [dict(row) for row in rows], "matches", partition)])
    repository.flush()
    repository.commit(second, [TableRows("fotmob_matches", [dict(row) for row in reversed(rows)], "matches", partition)])
    repository.flush()

    matches = [call for call in writer.calls if call[1]["table"] == "fotmob_matches"]
    assert [len(call[0]) for call in matches] == [5]
    (identity,) = repository._submitted_datasets
    assert identity[:5] == ("fotmob_matches", "matches", partition, first.batch_id, tuple(sorted(rows[0])))
    assert isinstance(identity[5], bytes) and len(identity[5]) == 5 * 34 + 4


def test_deduplication_never_collapses_rows_that_carry_identity():
    # Matches, players, teams… all carry their own id: two targets are two rows.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=2)

    for index in range(2):
        repository.commit(
            _commit(
                target_key=f"https://example/m/{index}", content_hash=str(index) * 64
            ),
            [
                TableRows(
                    "fotmob_matches",
                    [
                        {
                            "competition_id": "47",
                            "source_season_key": "2025/2026",
                            "match_id": str(index),
                        }
                    ],
                    "matches",
                    ("competition_id", "source_season_key"),
                )
            ],
        )

    matches = [call for call in writer.calls if call[1]["table"] == "fotmob_matches"]
    assert len(matches[0][0]) == 2


def _inventory_row(json_path="content.stats"):
    return {
        "target_type": "match",
        "competition_id": "47",
        "source_season_key": "2025/2026",
        "json_path": json_path,
        "disposition": "typed",
    }


def _inventory_commit(repository, index, rows):
    repository.commit(
        _commit(
            target_key=f"https://example/m/{index}", content_hash=str(index % 10) * 64
        ),
        [
            TableRows(
                "fotmob_field_inventory", rows, "field_inventory", ("target_type",)
            )
        ],
    )


def test_inventory_dedup_survives_flush():
    # Inventory rows carry no target identity, so a key seen once needs no
    # second row this run: matches of one season share almost every json_path,
    # and re-emitting them each flush wrote ~2.4M rows per iteration.
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=2)

    for index in range(4):  # two flushes of two targets, identical rows
        _inventory_commit(repository, index, [_inventory_row()])

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert len(inventory) == 1, "the second flush must not re-write a seen key"
    assert len(inventory[0][0]) == 1


def test_inventory_dedup_still_writes_new_keys_after_flush():
    writer = RecordingWriter()
    repository = FotMobRepository(writer=writer, batch_size=2)

    for index in range(2):
        _inventory_commit(repository, index, [_inventory_row()])
    for index in range(2, 4):
        _inventory_commit(
            repository, index, [_inventory_row(), _inventory_row("content.lineup")]
        )

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert [len(frame) for frame, _ in inventory] == [1, 1]
    assert set(inventory[1][0]["json_path"]) == {"content.lineup"}


class SeedTrino:
    def __init__(self, rows, fail=False):
        self.rows = rows
        self.fail = fail
        self.queries = []

    def table_exists(self, schema, table):
        return True

    def execute_query(self, sql):
        self.queries.append(sql)
        if self.fail:
            raise RuntimeError("trino down")
        if "SELECT run_id, batch_id, target_key, content_hash" in sql:
            return []
        if "COUNT(*)" in sql:
            return []
        return self.rows


class SeedWriter(RecordingWriter):
    def __init__(self, trino):
        super().__init__()
        self.trino = trino

    def _get_trino_manager(self):
        return self.trino


def test_inventory_preload_dedups_keys_already_written_by_earlier_runs():
    # Iterations resume mid-scope: paths a season's matches share were written
    # by earlier runs; one SELECT DISTINCT per scope replaces re-learning them.
    trino = SeedTrino([("content.stats", "typed")])
    writer = SeedWriter(trino)
    repository = FotMobRepository(writer=writer, batch_size=2)

    for index in range(2):
        _inventory_commit(
            repository, index, [_inventory_row(), _inventory_row("content.lineup")]
        )

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert len(inventory) == 1
    assert set(inventory[0][0]["json_path"]) == {"content.lineup"}
    preload_queries = [query for query in trino.queries if "SELECT DISTINCT" in query]
    assert len(preload_queries) == 1, "one seeding query per scope, not per row"
    assert "IN ('47', '47.0')" in preload_queries[0], "both VARCHAR spellings"
    assert "m.batch_id = i._target_batch_id" in preload_queries[0]
    assert f"m.parser_version = '{PARSER_VERSION}'" in preload_queries[0]


def test_inventory_preload_normalizes_float_string_spellings():
    # The table answers with whatever spelling it holds; an int 47 live row
    # must still collide with it after normalization.
    trino = SeedTrino([("content.stats", "typed")])
    writer = SeedWriter(trino)
    repository = FotMobRepository(writer=writer, batch_size=2)

    row = _inventory_row()
    row["competition_id"] = 47  # live rows carry ints
    _inventory_commit(repository, 0, [row])
    _inventory_commit(repository, 1, [])

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert inventory == [], "preloaded key must drop the live int-keyed row"


class SqliteInventory(SeedTrino):
    def __init__(self):
        super().__init__([])
        self.db = sqlite3.connect(":memory:")
        self.db.executescript("""
            CREATE TABLE fotmob_field_inventory (
                target_type, competition_id, source_season_key, json_path, disposition, _target_batch_id
            );
            CREATE TABLE fotmob_ingest_manifest (batch_id, parser_version, status);
        """)

    def execute_query(self, sql):
        self.queries.append(sql)
        return self.db.execute(sql.replace("iceberg.bronze.", "")).fetchall()


def test_discovery_inventory_shares_positive_keys_and_rechecks_a_miss():
    from scrapers.fotmob.load_meter import parse_sql
    from scrapers.fotmob.repository import DISCOVERY_INVENTORY_SCOPES

    trino = SqliteInventory()
    db = trino.db
    scopes = [(i, "2026" if i % 2 else "Cup '26")
              for i in range(1, DISCOVERY_INVENTORY_SCOPES + 1)]
    db.executemany("INSERT INTO fotmob_field_inventory VALUES ('league_season', ?, ?, ?, ?, ?)", [
        (f"{i}.0", "2026.0" if season == "2026" else season, "path", "typed", "good")
        for i, season in scopes
    ] + [
        ("1", "2026", "pending", "typed", "other-writer"),
        ("1", "2026", "old", "typed", "legacy"),
        ("1", "2026", "failed", "typed", "failed"),
        ("2", "2026", "other-scope", "typed", "good"),
    ])
    db.executemany("INSERT INTO fotmob_ingest_manifest VALUES (?, ?, ?)", [
        ("good", PARSER_VERSION, "not_modified"), ("legacy", LEGACY_PARSER_VERSION, "success"),
        ("failed", PARSER_VERSION, "schema_drift"),
    ])

    repo = FotMobRepository(writer=SeedWriter(trino), batch_size=100)
    with repo.discovery_inventory(scopes):
        for i, season in scopes:
            row = {**_inventory_row("path"), "target_type": "league_season",
                   "competition_id": i, "source_season_key": season}
            _inventory_commit(repo, i, [row])
        assert len(trino.queries) == 1
        tables = ["iceberg.bronze.fotmob_field_inventory", "iceberg.bronze.fotmob_ingest_manifest"]
        parsed = parse_sql(trino.queries[0], tables)
        assert not parsed.unparsed_fotmob
        assert set(parsed.operations) == {(table, "scan_read") for table in tables}
        assert repo._pending_rows == 0
        db.execute("INSERT INTO fotmob_ingest_manifest VALUES ('other-writer', ?, 'success')",
                   (PARSER_VERSION,))
        row = {**row, "competition_id": 1, "source_season_key": "2026"}
        incoming = [{**row, "json_path": path} for path in ("pending", "old", "failed", "other-scope")]
        incoming.append({**row, "disposition": "raw_only"})
        _inventory_commit(repo, 20, incoming)
        _inventory_commit(repo, 21, incoming)
    assert len(trino.queries) == 2
    assert {(r["json_path"], r["disposition"]) for rows in repo._pending.values() for r in rows} == {
        ("path", "raw_only"), ("old", "typed"), ("failed", "typed"), ("other-scope", "typed")
    }
    assert json.loads(repo._pending_manifest[-1]["actual_counts_json"]) == {"field_inventory": 5}
    db.close()


@pytest.mark.parametrize("preload_fails", [False, True])
def test_partial_or_failed_discovery_inventory_uses_authoritative_scoped_read(preload_fails, monkeypatch):
    trino = SqliteInventory()
    original = trino.execute_query

    def execute(sql):
        rows = original(sql)
        if "SELECT DISTINCT i.competition_id" in sql:
            if preload_fails:
                raise RuntimeError("grouped read unavailable")
            return rows[:1]
        return rows

    monkeypatch.setattr(trino, "execute_query", execute)
    trino.db.execute("INSERT INTO fotmob_ingest_manifest VALUES ('batch', ?, 'success')", (PARSER_VERSION,))
    scopes = [(1, "2026"), (2, "2026")]
    repo = FotMobRepository(writer=SeedWriter(trino), batch_size=100)
    for cid, season in scopes:
        trino.db.execute("INSERT INTO fotmob_field_inventory VALUES ('league_season', ?, ?, 'path', 'typed', 'batch')",
                         (str(cid), season))
    with repo.discovery_inventory(scopes):
        for cid, season in scopes:
            row = {**_inventory_row("path"), "target_type": "league_season",
                   "competition_id": cid, "source_season_key": season}
            _inventory_commit(repo, cid, [row])
    assert len(trino.queries) == (3 if preload_fails else 2)
    assert repo._pending_rows == 0
    assert not repo._discovery_inventory
    trino.db.close()


def test_scope_inventory_preloads_multiple_target_types_and_falls_back_on_error(monkeypatch):
    from scrapers.fotmob.load_meter import parse_sql

    trino = SqliteInventory()
    db = trino.db
    scopes = [(1, "2026"), (2, "Cup '26")]
    db.executemany(
        "INSERT INTO fotmob_field_inventory VALUES (?, ?, ?, ?, ?, ?)",
        [
            ("league_season", "1.0", "2026.0", "path", "typed", "good"),
            ("leaderboard", "2", "Cup '26", "path", "typed", "good"),
            ("match", "1", "2026", "content.stats", "typed", "good"),
            ("match", "2", "Cup '26", "content.stats", "typed", "good"),
            ("match", "1", "2026", "content.stale", "typed", "legacy"),
        ],
    )
    db.executemany(
        "INSERT INTO fotmob_ingest_manifest VALUES (?, ?, ?)",
        [("good", PARSER_VERSION, "success"), ("legacy", LEGACY_PARSER_VERSION, "success")],
    )

    repo = FotMobRepository(writer=SeedWriter(trino), batch_size=100)
    with repo.scope_inventory(scopes, ("league_season", "leaderboard", "match", "player")):
        for target_type, cid, season, path in [
            ("league_season", 1, "2026", "path"),
            ("leaderboard", 2, "Cup '26", "path"),
            ("match", 1, "2026", "content.stats"),
            ("match", 2, "Cup '26", "content.stats"),
        ]:
            row = {
                **_inventory_row(path),
                "target_type": target_type,
                "competition_id": cid,
                "source_season_key": season,
            }
            _inventory_commit(repo, cid * 10 + len(target_type), [row])
        assert len(trino.queries) == 1
        assert "player" not in trino.queries[0]
        tables = ["iceberg.bronze.fotmob_field_inventory", "iceberg.bronze.fotmob_ingest_manifest"]
        parsed = parse_sql(trino.queries[0], tables)
        assert not parsed.unparsed_fotmob
        assert set(parsed.operations) == {(table, "scan_read") for table in tables}
        assert repo._pending_rows == 0

        # Cache miss under an active scope_inventory falls back safely to _seed_scope_keys.
        miss_row = {
            **_inventory_row("content.stale"),
            "target_type": "match",
            "competition_id": 1,
            "source_season_key": "2026",
        }
        _inventory_commit(repo, 99, [miss_row])
    assert not repo._discovery_inventory
    assert len(trino.queries) == 2
    assert any(
        r["json_path"] == "content.stale"
        for rows in repo._pending.values()
        for r in rows
    )

    # Preload error leaves _discovery_inventory empty and falls back to scoped reads.
    def boom(sql):
        raise RuntimeError("trino down")

    monkeypatch.setattr(trino, "execute_query", boom)
    with repo.scope_inventory(scopes, ("match",)):
        assert repo._discovery_inventory == set()
    db.close()


def test_inventory_preload_skips_player_scope():
    trino = SeedTrino([])
    writer = SeedWriter(trino)
    repository = FotMobRepository(writer=writer, batch_size=2)

    row = _inventory_row()
    row["target_type"] = "player"
    row["competition_id"] = None
    row["source_season_key"] = None
    _inventory_commit(repository, 0, [row])
    _inventory_commit(repository, 1, [])

    assert not any("SELECT DISTINCT" in query for query in trino.queries)
    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert len(inventory) == 1


def test_inventory_preload_failure_fails_closed():
    trino = SeedTrino([], fail=True)
    writer = SeedWriter(trino)
    repository = FotMobRepository(writer=writer, batch_size=2)

    with pytest.raises(RuntimeError, match="trino down"):
        _inventory_commit(repository, 0, [_inventory_row()])

    assert len(trino.queries) == 1
    assert writer.calls == []


def test_inventory_preload_failure_does_not_leave_half_target_buffered():
    trino = SeedTrino([], fail=True)
    writer = SeedWriter(trino)
    repository = FotMobRepository(writer=writer, batch_size=2)
    commit = _commit()
    datasets = [
        TableRows(
            "fotmob_matches",
            [
                {
                    "competition_id": "47",
                    "source_season_key": "2025/2026",
                    "match_id": "1",
                }
            ],
            "matches",
            ("competition_id", "source_season_key"),
        ),
        TableRows(
            "fotmob_field_inventory",
            [_inventory_row()],
            "field_inventory",
            ("target_type",),
        ),
    ]

    with pytest.raises(RuntimeError, match="trino down"):
        repository.commit(commit, datasets)

    assert repository.flush() == []
    assert repository._pending == {}
    assert repository._pending_manifest == []

    trino.fail = False
    repository.commit(commit, datasets)
    repository.flush()

    written_tables = [call[1]["table"] for call in writer.calls]
    assert written_tables.count("fotmob_matches") == 1
    assert written_tables.count("fotmob_field_inventory") == 1
    assert written_tables.count("fotmob_ingest_manifest") == 1


class _ConflictWriter(ReconcileWriter):
    """Падает конфликтом коммита Iceberg — до записи или уже ПОСЛЕ неё.

    Второй режим моделирует настоящий staged-путь общего писателя: INSERT в
    цель коммитится и только потом удаляется временный стейдж, поэтому
    распознаваемый конфликт может прилететь, когда строки уже видны.
    """

    _CONFLICT = (
        "SQL execution failed: Failed to commit the transaction during write: "
        "conflicting files"
    )

    def __init__(self, *, table, when="before", times=1):
        super().__init__()
        self.table = table
        self.when = when
        self.times = times
        self.attempts = []

    def write_dataframe(self, df, **kwargs):
        table = kwargs["table"]
        self.attempts.append(table)
        if table == self.table and self.times:
            self.times -= 1
            if self.when == "after":
                # Коммит состоялся: строки уже видны, отказ пришёл на уборке.
                self.calls.append((df.copy(), dict(kwargs)))
                self.rows.setdefault(table, []).extend(df.to_dict("records"))
            raise RuntimeError(self._CONFLICT)
        return super().write_dataframe(df, **kwargs)


def _matches_dataset():
    return TableRows(
        "fotmob_matches",
        [{"competition_id": "289", "source_season_key": "2017/2019", "match_id": "1"}],
        "matches",
        ("competition_id", "source_season_key"),
    )


def test_flush_retries_commit_conflict_that_landed_nothing(monkeypatch):
    """Проигранная гонка снимка не должна стоить цели целиком (#1199).

    Общие bronze-таблицы FotMob пишет не только волна контура: замок B7 держит
    единственность СВОЕГО писателя, но чужой коммит в тот же снимок всё равно
    отправляет наш в ICEBERG_COMMIT_ERROR.
    """

    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", lambda _: None)
    writer = _ConflictWriter(table="fotmob_matches", when="before", times=2)
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    repository.flush()

    assert writer.attempts.count("fotmob_matches") == 3
    assert len(writer.rows["fotmob_matches"]) == 1
    assert len(writer.rows["fotmob_ingest_manifest"]) == 1


def test_flush_retry_does_not_duplicate_rows_a_conflict_reported_after_the_commit(
    monkeypatch,
):
    """Конфликт НЕ доказывает, что ничего не записалось.

    Общий писатель коммитит INSERT в цель и только потом удаляет временный
    стейдж, поэтому распознаваемый конфликт может прилететь уже после того, как
    строки стали видны. Ретрай вокруг одной физической записи задвоил бы цель;
    повтор всего flush() начинается со сверки по `_target_batch_id`, снимает
    подтверждённый пакет с буфера и дописывает только недостающее.
    """

    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", lambda _: None)
    writer = _ConflictWriter(table="fotmob_matches", when="after", times=1)
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    repository.flush()

    assert writer.attempts.count("fotmob_matches") == 1
    assert len(writer.rows["fotmob_matches"]) == 1
    assert len(writer.rows["fotmob_ingest_manifest"]) == 1
    assert any(
        'SELECT "_target_batch_id"' in query for query in writer.trino.queries
    )


def test_flush_retry_keeps_written_table_evidence_for_the_silver_gate(monkeypatch):
    """Список записанных таблиц обязан пережить ретрай.

    По нему даг строит `bronze_inputs_changed` и решает, пересобирать ли silver
    (`dag_ingest_fotmob.py:833-875`). Запись, чьи строки легли, но которая потом
    упала, своего пути не возвращает — значит подтвердить её может только сверка.
    Иначе повторённый flush даёт зелёный ран поверх устаревшей витрины.
    """

    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", lambda _: None)
    writer = _ConflictWriter(table="fotmob_matches", when="after", times=1)
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    paths = repository.flush()

    assert "iceberg.bronze.fotmob_matches" in paths
    assert "iceberg.bronze.fotmob_ingest_manifest" in paths
    assert len(paths) == len(set(paths))


def test_flush_retry_keeps_manifest_evidence_when_the_manifest_write_conflicts(
    monkeypatch,
):
    """То же самое для манифеста: он пишется последним и падает отдельно."""

    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", lambda _: None)
    writer = _ConflictWriter(table="fotmob_ingest_manifest", when="after", times=1)
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    paths = repository.flush()

    assert "iceberg.bronze.fotmob_matches" in paths
    assert "iceberg.bronze.fotmob_ingest_manifest" in paths
    assert len(writer.rows["fotmob_ingest_manifest"]) == 1
    assert len(writer.rows["fotmob_matches"]) == 1


def test_flush_without_any_conflict_reports_exactly_what_it_wrote():
    """Регрессия: обычный flush не должен приобрести лишних путей."""

    writer = ReconcileWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    paths = repository.flush()

    assert paths == [
        "iceberg.bronze.fotmob_matches",
        "iceberg.bronze.fotmob_ingest_manifest",
    ]


def test_flush_retry_ignores_every_failure_that_is_not_a_commit_conflict(monkeypatch):
    """Отказ, после которого строки могли остаться, повторять нельзя."""

    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", lambda _: None)
    writer = ReconcileWriter(fail_after_commit="fotmob_matches")
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    with pytest.raises(RuntimeError, match="lost writer response"):
        repository.flush()

    assert len(writer.rows["fotmob_matches"]) == 1
    assert "fotmob_ingest_manifest" not in writer.rows


def test_flush_conflict_that_never_clears_fails_the_target_on_a_bounded_schedule(
    monkeypatch,
):
    """Исчерпанный ретрай красит цель, а паузы — ровно те, что заявлены."""

    slept = []
    monkeypatch.setattr("scrapers.fotmob.repository.time.sleep", slept.append)
    monkeypatch.setattr("scrapers.fotmob.repository.random.uniform", lambda _a, _b: 0.0)
    writer = _ConflictWriter(table="fotmob_matches", when="before", times=99)
    repository = FotMobRepository(writer=writer, batch_size=50)

    repository.commit(_commit(), [_matches_dataset()])
    with pytest.raises(RuntimeError, match="conflicting files"):
        repository.flush()

    assert writer.attempts.count("fotmob_matches") == _COMMIT_CONFLICT_RETRIES
    assert slept == [0.5, 1.0, 2.0, 4.0]
    assert "fotmob_matches" not in writer.rows


def test_failed_flush_retry_writes_inventory_rows_exactly_once():
    # A failed flush keeps both the buffer and the seen keys: the retry must
    # re-append the very same rows, not lose them to the dedup set.
    class FlakyWriter(RecordingWriter):
        def __init__(self):
            super().__init__()
            self.failures = 1

        def write_dataframe(self, df, **kwargs):
            if self.failures:
                self.failures -= 1
                raise RuntimeError("iceberg commit failed")
            return super().write_dataframe(df, **kwargs)

    writer = FlakyWriter()
    repository = FotMobRepository(writer=writer, batch_size=2)

    _inventory_commit(repository, 0, [_inventory_row()])
    with pytest.raises(RuntimeError):
        _inventory_commit(repository, 1, [_inventory_row("content.lineup")])
    repository.flush()

    inventory = [
        call for call in writer.calls if call[1]["table"] == "fotmob_field_inventory"
    ]
    assert len(inventory) == 1
    assert set(inventory[0][0]["json_path"]) == {"content.stats", "content.lineup"}


@pytest.mark.parametrize("table,season_column", [
    ("fotmob_competition_seasons", "source_season_key"),
    ("fotmob_competition_season_history", "history_season_label"),
])
@pytest.mark.parametrize("payload_changed", [False, True])
def test_reobserved_seasons_compare_payload_without_discovery_time(
    table, season_column, payload_changed,
):
    writer = ReconcileWriter()
    commit = _commit(target_type="competition_seasons")
    stored = {
        "competition_id": "289", season_column: "2025/2026",
        "winner_name": "Alpha", "discovered_at": datetime(2026, 9, 23),
        "_target_batch_id": commit.batch_id,
    }
    writer.rows[table] = [stored.copy()]
    writer.rows["fotmob_ingest_manifest"] = [commit.manifest_row()]
    pending = {**stored, "discovered_at": datetime(2026, 9, 25)}
    if payload_changed:
        pending["winner_name"] = "Beta"
    repository = FotMobRepository(writer=writer, batch_size=500)
    repository.commit(commit, [TableRows(table, [pending], "competition_seasons")])

    if payload_changed:
        with pytest.raises(RuntimeError, match="with matching row identity"):
            repository.flush()
    else:
        repository.flush()
    assert writer.rows[table] == [stored]
    assert not [call for call in writer.calls if call[1]["table"] == table]


def test_reparsed_seasons_collide_under_one_batch_and_fail_the_reconcile():
    # The #1234 incident in one test: 46 rows of the pre-#1230 parse are
    # already stored under the content-only batch id, the new parse of the very
    # same bytes yields 34, and the reconcile refuses to append into a batch
    # that holds a different row count -- killing the whole wave buffer.
    writer = ReconcileWriter()
    commit = _commit(target_type="competition_seasons")
    stored = [
        {"_target_batch_id": commit.batch_id, "source_season_key": f"s{index}"}
        for index in range(46)
    ]
    writer.rows["fotmob_competition_seasons"] = stored
    # Пачка завершена (строка в журнале есть) — значит 46 строк не обломок
    # прерванной записи, и сверка обязана падать закрыто (#1311).
    writer.rows["fotmob_ingest_manifest"] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=500)
    repository.commit(
        commit,
        [
            TableRows(
                "fotmob_competition_seasons",
                [
                    {"competition_id": "289", "source_season_key": f"s{index}"}
                    for index in range(34)
                ],
                "competition_seasons",
                ("competition_id",),
            )
        ],
    )

    with pytest.raises(
        RuntimeError, match="has 46 stored rows; expected either 0 or 34"
    ):
        repository.flush()


def test_seasons_parse_identity_gives_the_reparse_its_own_batch():
    # With the parse identity in the batch id the same bytes land in a fresh
    # batch: the 46 historical rows stay, the 34 new ones are appended.
    writer = ReconcileWriter()
    old = _commit(
        target_type="competition_seasons",
        observation_id="seasons-parser:fotmob-seasons-v1",
    )
    new = _commit(
        target_type="competition_seasons",
        observation_id="seasons-parser:fotmob-seasons-v2",
    )
    assert old.batch_id != new.batch_id
    writer.rows["fotmob_competition_seasons"] = [
        {"_target_batch_id": old.batch_id, "source_season_key": f"s{index}"}
        for index in range(46)
    ]
    repository = FotMobRepository(writer=writer, batch_size=500)
    repository.commit(
        new,
        [
            TableRows(
                "fotmob_competition_seasons",
                [
                    {"competition_id": "289", "source_season_key": f"s{index}"}
                    for index in range(34)
                ],
                "competition_seasons",
                ("competition_id",),
            )
        ],
    )
    repository.flush()

    counts = {}
    for row in writer.rows["fotmob_competition_seasons"]:
        counts[row["_target_batch_id"]] = counts.get(row["_target_batch_id"], 0) + 1
    assert counts == {old.batch_id: 46, new.batch_id: 34}


# --- В1 (#1242): замок писателя вокруг записи, а не вокруг рана -------------


class _CountingGuard:
    """Общий межпроцессный замок писателя, каким его видит репозиторий."""

    def __init__(self, *, delay_table=None, writer=None):
        self._lock = threading.Lock()
        self.entries = 0
        self.max_concurrent = 0
        self._live = 0
        self._live_lock = threading.Lock()
        self._delay_table = delay_table
        self._writer = writer

    def __call__(self):
        return self

    def __enter__(self):
        self._lock.acquire()
        with self._live_lock:
            self.entries += 1
            self._live += 1
            self.max_concurrent = max(self.max_concurrent, self._live)
        return True

    def __exit__(self, *exc_info):
        with self._live_lock:
            self._live -= 1
        self._lock.release()
        return False


class _SlowReconcileWriter(ReconcileWriter):
    """Писатель, чья запись первой таблицы длится заметное время.

    Без замка это окно и есть дефект: второй писатель успевает сверить пачку с
    хранилищем, пока первая запись ещё не видна.
    """

    def __init__(self, slow_table, delay=0.05):
        super().__init__()
        self.slow_table = slow_table
        self.delay = delay

    def write_dataframe(self, df, **kwargs):
        if kwargs["table"] == self.slow_table:
            time.sleep(self.delay)
        return super().write_dataframe(df, **kwargs)


def _match_dataset(match_id):
    return TableRows(
        "fotmob_matches",
        [
            {
                "competition_id": "289",
                "source_season_key": "2017/2019",
                "match_id": str(match_id),
            }
        ],
        "matches",
        ("competition_id", "source_season_key"),
    )


def _writer_pair(writer, guard):
    # 50 целей в пачке: обе стороны держат буфер, пока flush не позовут явно.
    wave = FotMobRepository(writer=writer, batch_size=50, write_guard=guard)
    campaign = FotMobRepository(writer=writer, batch_size=50, write_guard=guard)
    return wave, campaign


def _shared_and_unique_commits():
    """Одна общая цель (тот же batch_id у обоих) плюс по одной своей."""

    shared = _commit(target_key="shared-target", content_hash="c" * 64)
    wave_only = _commit(target_key="wave-target", content_hash="d" * 64)
    campaign_only = _commit(target_key="campaign-target", content_hash="e" * 64)
    return shared, wave_only, campaign_only


def _batch_counts(writer, table):
    column = "_target_batch_id" if table != "fotmob_ingest_manifest" else "batch_id"
    counts = {}
    for row in writer.rows.get(table, []):
        counts[row[column]] = counts.get(row[column], 0) + 1
    return counts


def test_two_writers_interleaved_keep_exactly_once_under_one_guard():
    writer = ReconcileWriter()
    guard = _CountingGuard()
    wave, campaign = _writer_pair(writer, guard)
    shared, wave_only, campaign_only = _shared_and_unique_commits()

    wave.commit(shared, [_match_dataset(1)])
    wave.commit(wave_only, [_match_dataset(2)])
    campaign.commit(shared, [_match_dataset(1)])
    campaign.commit(campaign_only, [_match_dataset(3)])

    campaign.flush()
    wave.flush()

    assert _batch_counts(writer, "fotmob_matches") == {
        shared.batch_id: 1,
        wave_only.batch_id: 1,
        campaign_only.batch_id: 1,
    }
    # Ничего не потеряно: три уникальные пачки по одной строке.
    assert len(writer.rows["fotmob_matches"]) == 3
    manifest = _batch_counts(writer, "fotmob_ingest_manifest")
    assert set(manifest) == {
        shared.batch_id,
        wave_only.batch_id,
        campaign_only.batch_id,
    }
    # Замок входился на каждую физическую запись, а не один раз на процесс.
    assert guard.entries >= 2
    assert guard.max_concurrent == 1


def test_two_writers_flushing_in_parallel_keep_exactly_once():
    writer = _SlowReconcileWriter("fotmob_matches")
    guard = _CountingGuard()
    wave, campaign = _writer_pair(writer, guard)
    shared, wave_only, campaign_only = _shared_and_unique_commits()

    wave.commit(shared, [_match_dataset(1)])
    wave.commit(wave_only, [_match_dataset(2)])
    campaign.commit(shared, [_match_dataset(1)])
    campaign.commit(campaign_only, [_match_dataset(3)])

    errors: list[BaseException] = []

    def flush(repository):
        try:
            repository.flush()
        except BaseException as exc:  # noqa: BLE001 - тест обязан увидеть отказ
            errors.append(exc)

    threads = [
        threading.Thread(target=flush, args=(wave,)),
        threading.Thread(target=flush, args=(campaign,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert errors == []
    assert _batch_counts(writer, "fotmob_matches") == {
        shared.batch_id: 1,
        wave_only.batch_id: 1,
        campaign_only.batch_id: 1,
    }
    assert len(writer.rows["fotmob_matches"]) == 3
    assert guard.max_concurrent == 1


def test_parallel_flush_without_guard_breaks_exactly_once():
    """Контроль: тест выше ловит дефект, а не проходит сам собой."""

    writer = _SlowReconcileWriter("fotmob_matches")
    shared, wave_only, campaign_only = _shared_and_unique_commits()
    wave = FotMobRepository(writer=writer, batch_size=50)
    campaign = FotMobRepository(writer=writer, batch_size=50)

    wave.commit(shared, [_match_dataset(1)])
    wave.commit(wave_only, [_match_dataset(2)])
    campaign.commit(shared, [_match_dataset(1)])
    campaign.commit(campaign_only, [_match_dataset(3)])

    errors: list[BaseException] = []

    def flush(repository):
        try:
            repository.flush()
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [
        threading.Thread(target=flush, args=(wave,)),
        threading.Thread(target=flush, args=(campaign,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    duplicated = _batch_counts(writer, "fotmob_matches").get(shared.batch_id, 0) > 1
    assert duplicated or errors, (
        "без общего замка одновременный flush обязан задвоить пачку или упасть"
    )


def test_write_guard_is_not_held_between_writes():
    writer = ReconcileWriter()
    guard = _CountingGuard()
    repository = FotMobRepository(writer=writer, batch_size=2, write_guard=guard)

    repository.ensure_schema()
    after_schema = guard.entries
    assert after_schema == 1

    repository.commit(_commit(target_key="one", content_hash="1" * 64))
    assert guard.entries == after_schema, "буферизованный commit не пишет и не ждёт"

    repository.commit(_commit(target_key="two", content_hash="2" * 64))
    repository.flush()
    assert guard.entries == after_schema + 1
    assert guard.max_concurrent == 1

    # Пустой буфер не берёт замок вовсе.
    assert repository.flush() == []
    assert guard.entries == after_schema + 1


def test_lost_write_guard_fails_every_later_write_immediately():
    class _Refusing:
        def __init__(self):
            self.attempts = 0

        def __call__(self):
            self.attempts += 1
            raise RuntimeError("WriterLockBusy: another FotMob writer holds the lock")

    guard = _Refusing()
    writer = ReconcileWriter()
    repository = FotMobRepository(writer=writer, batch_size=50, write_guard=guard)
    repository.commit(_commit(target_key="one", content_hash="1" * 64))
    repository.commit(_commit(target_key="two", content_hash="2" * 64))

    with pytest.raises(RuntimeError, match="WriterLockBusy"):
        repository.flush()
    assert guard.attempts == 1

    with pytest.raises(RuntimeError, match="WriterLockBusy"):
        repository.flush()
    with pytest.raises(RuntimeError, match="WriterLockBusy"):
        repository.ensure_current_views()
    # Повторного ожидания замка нет: отказ поднимается из памяти процесса.
    assert guard.attempts == 1
    assert writer.rows == {}


def test_unbuffered_writers_keep_exactly_once_under_one_guard():
    """batch_size=1 сверяет пачку с хранилищем так же, как буферизованный путь.

    Прямая запись обходила сверку `_reconcile_pending_table`, и два писателя под
    одним замком клали одну и ту же пачку дважды — каждый в свой заход.
    """

    writer = ReconcileWriter()
    guard = _CountingGuard()
    shared = _commit(target_key="shared-target", content_hash="c" * 64)
    wave = FotMobRepository(writer=writer, batch_size=1, write_guard=guard)
    campaign = FotMobRepository(writer=writer, batch_size=1, write_guard=guard)

    wave.commit(shared, [_match_dataset(1)])
    campaign.commit(shared, [_match_dataset(1)])

    assert _batch_counts(writer, "fotmob_matches") == {shared.batch_id: 1}
    assert len(writer.rows["fotmob_matches"]) == 1
    manifest = [
        row for row in writer.rows["fotmob_ingest_manifest"]
        if row["batch_id"] == shared.batch_id
    ]
    assert len(manifest) == 1
    assert manifest[0]["status"] == "success"
    assert manifest[0]["run_id"] == shared.run_id
    assert guard.max_concurrent == 1


def test_memory_repository_reports_its_manifest_index_as_loaded():
    """Двойник памяти — сам себе индекс: lookup у него не стоит запроса.

    Без этого признака подсчёт долга волны молча выключался бы на всех тестах
    полного рана, и гейт индекса выглядел бы рабочим, ничего не проверяя.
    """

    assert MemoryFotMobRepository().manifest_index_loaded is True

def test_1289_equal_count_cannot_confirm_different_rows():
    writer = ReconcileWriter()
    commit = _commit()
    writer.rows['fotmob_matches'] = [
        {**_match_dataset('wrong').rows[0], '_target_batch_id': commit.batch_id}
    ]
    writer.rows[MANIFEST_TABLE] = [commit.manifest_row()]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_match_dataset('right')])
    with pytest.raises(RuntimeError, match='identity'):
        repository.flush()
    assert writer.rows['fotmob_matches'][0]['match_id'] == 'wrong'


def test_1289_exact_submission_repeat_writes_one_physical_dataset():
    writer = ReconcileWriter()
    commit = _commit()
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_match_dataset('1')])
    repository.commit(commit, [_match_dataset('1')])
    repository.flush()
    assert len(writer.rows['fotmob_matches']) == 1
    assert len(writer.rows[MANIFEST_TABLE]) == 1
    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(commit, [_match_dataset('1')])
    restarted.flush()
    assert len(writer.rows['fotmob_matches']) == 1


def test_1289_interrupted_manifest_does_not_block_orphan_recovery():
    writer = ReconcileWriter()
    commit = _commit()
    interrupted = {**commit.manifest_row(), 'status': 'interrupted'}
    writer.rows[MANIFEST_TABLE] = [interrupted]
    writer.rows['fotmob_matches'] = [
        {**_match_dataset('wrong').rows[0], '_target_batch_id': commit.batch_id},
        {**_match_dataset('extra').rows[0], '_target_batch_id': commit.batch_id},
    ]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_match_dataset('right')])
    repository.flush()
    assert [row['match_id'] for row in writer.rows['fotmob_matches']] == ['right']
    assert [row['status'] for row in writer.rows[MANIFEST_TABLE]] == [
        'interrupted', 'success'
    ]


def test_1289_abort_records_only_interruption_and_next_attempt_succeeds():
    writer = ReconcileWriter(fail_after_commit='fotmob_matches')
    commit = _commit()
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_match_dataset('1')])
    with pytest.raises(RuntimeError, match='lost writer response'):
        repository.flush()
    repository.abort('terminated by signal 15')
    assert [row['status'] for row in writer.rows[MANIFEST_TABLE]] == ['interrupted']
    assert repository.latest_success(commit.target_key) is None
    assert repository.flush() == []
    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(_commit(run_id='retry'), [_match_dataset('1')])
    restarted.flush()
    assert len(writer.rows['fotmob_matches']) == 1
    assert writer.rows[MANIFEST_TABLE][-1]['status'] == 'success'


def test_1289_abort_preserves_a_success_that_landed_before_lost_response():
    writer = ReconcileWriter(fail_after_commit=MANIFEST_TABLE)
    commit = _commit()
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [_match_dataset('1')])
    with pytest.raises(RuntimeError, match='lost writer response'):
        repository.flush()
    repository.abort('terminated by signal 15')
    assert [row['status'] for row in writer.rows[MANIFEST_TABLE]] == ['success']
    assert len(writer.rows['fotmob_matches']) == 1


def test_1289_inventory_reordered_after_lost_response_uses_pending_keys_only():
    writer = ReconcileWriter(fail_after_commit='fotmob_field_inventory')
    first = FotMobRepository(writer=writer, batch_size=50)
    a = _commit(target_key='A')
    b = _commit(target_key='B')
    first.commit(b, [_inventory_dataset(['x', 'y', 'z', 'u', 'v'])])
    first.commit(a, [_inventory_dataset(['x', 'y', 'z', 'p', 'q'])])
    with pytest.raises(RuntimeError, match='lost writer response'):
        first.flush()
    first.abort('terminated by signal 15')
    retry = FotMobRepository(writer=writer, batch_size=50)
    retry.commit(a, [_inventory_dataset(['x', 'y', 'z', 'p', 'q'])])
    retry.commit(b, [_inventory_dataset(['x', 'y', 'z', 'u', 'v'])])
    retry.flush()
    # Shared x/y/z may have another batch owner. Logical keys are all retained.
    assert {row['json_path'] for row in writer.rows['fotmob_field_inventory']} == {
        'x', 'y', 'z', 'p', 'q', 'u', 'v'
    }
    assert all(row['status'] == 'success' for row in writer.rows[MANIFEST_TABLE][-2:])


def test_1289_reconciliation_failure_cannot_be_treated_as_empty_storage(monkeypatch):
    writer = ReconcileWriter()
    writer.rows['fotmob_matches'] = [{'match_id': '1'}]
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(_commit(), [_match_dataset('1')])
    with pytest.raises(RuntimeError, match='cannot reconcile'):
        repository.flush()
    assert writer.calls == []


def test_1289_row_order_and_changed_observation_time_do_not_change_identity():
    writer = ReconcileWriter()
    commit = _commit()
    original = TableRows('fotmob_matches', [
        {**_match_dataset('1').rows[0], 'observed_at': datetime(2026, 7, 11)},
        {**_match_dataset('2').rows[0], 'observed_at': datetime(2026, 7, 11)},
    ], 'matches', ('competition_id', 'source_season_key'))
    first = FotMobRepository(writer=writer, batch_size=50)
    first.commit(commit, [original])
    first.flush()
    replay = TableRows(original.table, [
        {**row, 'observed_at': datetime(2026, 10, 8)} for row in reversed(original.rows)
    ], original.entity_type, original.partition_cols)
    retry = FotMobRepository(writer=writer, batch_size=50)
    retry.commit(_commit(run_id='revalidated'), [replay])
    retry.flush()
    assert len(writer.rows['fotmob_matches']) == 2
    assert len(writer.rows[MANIFEST_TABLE]) == 2


def test_1289_different_column_names_are_not_an_exact_repeated_submission():
    writer = ReconcileWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)
    base = _match_dataset('1')
    left = TableRows(base.table, [{**base.rows[0], 'x': 7}], base.entity_type, base.partition_cols)
    right = TableRows(base.table, [{**base.rows[0], 'y': 7}], base.entity_type, base.partition_cols)
    repository.commit(_commit(), [left])
    repository.flush()
    repository.commit(_commit(run_id='different-columns'), [right])
    with pytest.raises(RuntimeError, match='row identity'):
        repository.flush()
    assert writer.rows['fotmob_matches'][0]['x'] == 7
    assert 'y' not in writer.rows['fotmob_matches'][0]
    assert len(writer.rows[MANIFEST_TABLE]) == 1


def test_1289_failed_abort_cannot_be_followed_by_a_payload_flush(monkeypatch):
    writer = ReconcileWriter()
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(_commit(), [_match_dataset('1')])
    query = writer.trino.execute_query
    # Force the initial diagnostic read to fail, before abort edits its buffer.
    monkeypatch.setattr(repository, '_reconcile_pending_manifest',
                        lambda: (_ for _ in ()).throw(RuntimeError('catalog read failed')))
    with pytest.raises(RuntimeError, match='catalog read failed'):
        repository.abort('terminated by signal 15')
    monkeypatch.undo()
    writer.trino.execute_query = query
    with pytest.raises(RuntimeError, match='interrupted'):
        repository.flush()
    assert writer.calls == []


@pytest.mark.parametrize("lost_response", [False, True])
def test_1771_confirmed_old_team_parse_is_merged_atomically(caplog, lost_response):
    writer = ReconcileWriter()
    commit = _commit(target_type="team", target_key="team-target", entity_id="1")
    current = {"team_id": "1", "overview_json": False, "snapshot_date": "2026-07-11"}
    dataset = TableRows("fotmob_team_snapshots", [current], "team_snapshots")
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [dataset])
    repository.flush()
    old = writer.rows["fotmob_team_snapshots"][0]
    old["overview_json"] = "{}"  # Previous parser collapsed scalar overview.
    neighbor = {**old, "team_id": "2", "_target_batch_id": "neighbor"}
    writer.rows["fotmob_team_snapshots"].append(neighbor.copy())
    writer.fail_after_commit = "fotmob_team_snapshots" if lost_response else None
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [dataset])
    if lost_response:
        with pytest.raises(RuntimeError, match="lost writer response"):
            repository.flush()
    paths = repository.flush()
    assert "iceberg.bronze.fotmob_team_snapshots" in paths
    assert repository.flush() == []
    restarted = FotMobRepository(writer=writer, batch_size=50)
    restarted.commit(commit, [dataset])
    restarted.flush()
    rows = writer.rows["fotmob_team_snapshots"]
    assert len(rows) == 2
    assert rows[0] == neighbor
    assert rows[1]["overview_json"] == "false"
    assert rows[1]["_target_batch_id"] == commit.batch_id
    merges = [kwargs for _, kwargs in writer.calls if kwargs.get("merge_keys")]
    assert len(merges) == 1
    assert merges[0]["merge_keys"] == ("_target_batch_id",)
    assert not merges[0].get("delete_filter")
    if not lost_response:
        assert "changed parser representation" in caplog.text
        assert commit.batch_id in caplog.text
        assert "fotmob_team_snapshots" in caplog.text


@pytest.mark.parametrize("corruption", ["team_id", "_payload_sha256", "_parser_version", "missing_hash", "duplicate", "manifest_hash", "manifest_target", "manifest_entity"])
def test_1771_team_merge_requires_matching_singleton_evidence(corruption):
    writer = ReconcileWriter()
    commit = _commit(target_type="team", target_key="team-target", entity_id="1")
    dataset = TableRows("fotmob_team_snapshots", [{"team_id": "1", "overview_json": False, "snapshot_date": "2026-07-11"}], "team_snapshots")
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [dataset])
    repository.flush()
    old = writer.rows["fotmob_team_snapshots"][0]
    old["overview_json"] = "{}"
    if corruption == "duplicate":
        writer.rows["fotmob_team_snapshots"].append(old.copy())
    elif corruption == "missing_hash":
        old.pop("_payload_sha256")
    elif corruption.startswith("manifest_"):
        column = {"manifest_hash": "content_hash", "manifest_target": "target_key", "manifest_entity": "entity_id"}[corruption]
        writer.rows[MANIFEST_TABLE][0][column] = "wrong"
    else:
        old[corruption] = "wrong"
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(commit, [dataset])
    with pytest.raises(RuntimeError, match="expected either 0 or 1"):
        repository.flush()
    assert not any(kwargs.get("merge_keys") for _, kwargs in writer.calls)


@pytest.mark.parametrize("backend", ["memory", "sql"])
def test_missing_players_cooldown_and_attempt_order_survive_build_change(monkeypatch, backend):
    import re
    import sqlite3
    from types import SimpleNamespace
    import scrapers.fotmob.repository as module

    now = datetime(2026, 10, 30, 12)
    monkeypatch.setattr(module, "utc_now", lambda: now)
    memory = MemoryFotMobRepository()
    memory.commit(_commit(target_type="team", entity_id="1"), [TableRows(
        "fotmob_squad_snapshots",
        [{"team_id": "1", "member_type": "player", "member_id": str(i)}
         for i in range(1, 7)], "squad_snapshots",
    )])
    # Exercise the actual selection SQL with only Trino syntax adapted to SQLite.
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE fotmob_squad_snapshots_current(member_type TEXT, member_id TEXT);
        CREATE TABLE fotmob_player_snapshots_current(player_id TEXT);
        CREATE TABLE fotmob_ingest_manifest(
            entity_id TEXT, target_type TEXT, attempts INTEGER, status TEXT,
            completed_at TEXT, target_key TEXT);
    """)
    db.executemany("INSERT INTO fotmob_squad_snapshots_current VALUES ('player', ?)",
                   [(str(i),) for i in range(1, 7)])

    def execute(sql):
        sql = sql.replace(f"{repository.catalog}.{repository.schema}.", "")
        sql = re.sub(r"TRY_CAST\(([^()]+) AS BIGINT\)", r"CAST(\1 AS INTEGER)", sql)
        sql = sql.replace("TIMESTAMP '", "'")
        return db.execute(sql).fetchall()

    trino = SimpleNamespace(table_exists=lambda *args: True, execute_query=execute)
    repository = FotMobRepository(writer=SimpleNamespace(_get_trino_manager=lambda: trino))
    select = (memory if backend == "memory" else repository).missing_current_squad_player_ids

    def attempt(player_id, status, completed, build="old-build"):
        key = f"https://www.fotmob.com/_next/data/{build}/players/{player_id}.json"
        memory.commit(_commit(target_type="player", entity_id=str(player_id),
                              target_key=key, status=status, attempts=1,
                              completed_at=completed), [])
        db.execute("INSERT INTO fotmob_ingest_manifest VALUES (?, 'player', 1, ?, ?, ?)",
                   (str(player_id), status.value, completed.isoformat(sep=" "), key))

    assert select(2) == [1, 2]
    for i in (1, 2):
        attempt(i, ManifestStatus.NOT_AVAILABLE, now)
    assert select(2) == [3, 4]
    # Success without a typed card must remain repairable. Existing typed cards
    # stay excluded, and non-success attempts participate in the fair ordering.
    attempt(3, ManifestStatus.RETRYABLE_FAILURE, now + timedelta(hours=1))
    attempt(4, ManifestStatus.TERMINAL_FAILURE, now + timedelta(hours=1))
    attempt(5, ManifestStatus.SUCCESS, now + timedelta(hours=2))
    memory.tables["fotmob_player_snapshots"] = [{"player_id": "6"}]
    db.execute("INSERT INTO fotmob_player_snapshots_current VALUES ('6')")
    now += timedelta(hours=24) - timedelta(microseconds=1)
    assert select(10) == [3, 4, 5]
    now += timedelta(microseconds=1)
    assert select(2) == [1, 2]  # exact cooldown boundary, oldest attempts first
    assert select(10) == [1, 2, 3, 4, 5]
    # A new build URL still updates the same entity's attempt history.
    attempt(1, ManifestStatus.NOT_AVAILABLE, now, build="new-build")
    attempt(2, ManifestStatus.NOT_AVAILABLE, now, build="new-build")
    assert select(2) == [3, 4]
    attempt(3, ManifestStatus.RETRYABLE_FAILURE, now)
    assert select(2) == [4, 5]  # select by age, return canonical numeric order
    attempt(4, ManifestStatus.RETRYABLE_FAILURE, now + timedelta(seconds=1))
    assert select(2) == [3, 5]  # priority order is 5, 3; output must be sorted
    db.close()


class SquadTrino:
    def __init__(self, rows=(), exists=True):
        self.rows = rows
        self.exists = exists
        self.queries = []

    def table_exists(self, schema, table):
        return self.exists and table == "fotmob_squad_snapshots_current"

    def execute_query(self, sql):
        self.queries.append(sql)
        return self.rows


class SquadWriter(RecordingWriter):
    def __init__(self, rows=(), exists=True):
        super().__init__()
        self.trino = SquadTrino(rows=rows, exists=exists)

    def _get_trino_manager(self):
        return self.trino


def test_batch_squad_ids_use_one_query_and_preserve_buffered_rows():
    writer = SquadWriter(rows=[(30,), ("bad",), 40])
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        _commit(target_type="team", entity_id="1"),
        [TableRows("fotmob_squad_snapshots", [
            {"team_id": "1", "member_type": "player", "member_id": "20"},
            {"team_id": "1", "member_type": "coach", "member_id": "99"},
        ], "squad_snapshots")],
    )

    assert repository.current_squad_player_ids_for_teams(["1", "2", "1"]) == {20, 30, 40}
    assert len(writer.trino.queries) == 1
    sql = writer.trino.queries[0]
    assert "team_id IN ('1', '2')" in sql
    assert "member_type = 'player'" in sql
    assert "member_id IS NOT NULL" in sql


def test_batch_squad_ids_empty_input_does_not_query():
    writer = SquadWriter()
    repository = FotMobRepository(writer=writer)
    assert repository.current_squad_player_ids_for_teams([]) == set()
    assert writer.trino.queries == []


def test_batch_squad_ids_missing_view_returns_latest_buffered_batch():
    writer = SquadWriter(exists=False)
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.commit(
        _commit(target_type="team", entity_id="1", target_key="team-old",
                content_hash="1" * 64, fetched_at=datetime(2026, 7, 11, 8, 30)),
        [TableRows("fotmob_squad_snapshots", [
            {"team_id": "1", "member_type": "player", "member_id": "10"},
        ], "squad_snapshots")],
    )
    repository.commit(
        _commit(target_type="team", entity_id="1", target_key="team-new",
                content_hash="2" * 64, fetched_at=datetime(2026, 7, 11, 9, 30)),
        [TableRows("fotmob_squad_snapshots", [
            {"team_id": "1", "member_type": "player", "member_id": "20"},
        ], "squad_snapshots")],
    )

    assert repository.current_squad_player_ids_for_teams(["1"]) == {20}
    assert writer.trino.queries == []


def test_single_squad_lookup_delegates_to_batch(monkeypatch):
    repository = FotMobRepository(writer=RecordingWriter())
    calls = []
    monkeypatch.setattr(
        repository, "current_squad_player_ids_for_teams",
        lambda team_ids: calls.append(list(team_ids)) or {99},
    )
    assert repository.current_squad_player_ids(7) == {99}
    assert calls == [[7]]


def _attempt_preload_row(
    target_key,
    batch_id,
    target_type,
    entity_id,
    *,
    status="retryable_failure",
    completed="2026-07-10 00:00:00",
    run_id="run-preloaded",
    error_code="http_error",
    parser_version=PARSER_VERSION,
):
    return (
        target_key,
        batch_id,
        "c" * 64,
        "file:///raw/x.gz",
        parser_version,
        status,
        False,
        completed,
        completed,
        "{}",
        "{}",
        error_code,
        run_id,
        target_type,
        entity_id,
    )


def test_preloaded_manifest_answers_latest_entity_attempt_without_trino_queries():
    class AttemptPreloadTrino(PreloadTrino):
        def __init__(self, attempt_rows):
            super().__init__([])
            self.attempt_rows = attempt_rows

        def execute_query(self, sql):
            self.queries.append(sql)
            if "run_id, target_type, entity_id" in sql:
                return self.attempt_rows
            if "WHERE target_type =" in sql and "run_id = 'specific-run'" in sql:
                return [
                    (
                        "https://example/match/42",
                        "fm1-run-specific",
                        "c" * 64,
                        "file:///raw/x.gz",
                        PARSER_VERSION,
                        ManifestStatus.NOT_AVAILABLE.value,
                        False,
                        "2026-07-11 00:00:00",
                        "2026-07-11 00:00:00",
                        "{}",
                        "{}",
                        "source_data_not_found",
                        "specific-run",
                    )
                ]
            return []

    class AttemptPreloadWriter(RecordingWriter):
        def __init__(self, attempt_rows):
            super().__init__()
            self.trino = AttemptPreloadTrino(attempt_rows)

        def _get_trino_manager(self):
            return self.trino

    writer = AttemptPreloadWriter(
        [
            _attempt_preload_row(
                "https://example/match/42",
                "fm1-drift",
                "match",
                "42",
                status=ManifestStatus.SCHEMA_DRIFT.value,
                completed="2026-07-10 01:00:00",
                run_id="run-1",
                error_code="schema_drift",
            ),
            _attempt_preload_row(
                "https://example/match/43",
                "fm1-na",
                "match",
                "43",
                status=ManifestStatus.NOT_AVAILABLE.value,
                completed="2026-07-10 02:00:00",
                run_id="run-2",
                error_code="source_data_not_found",
            ),
        ]
    )
    repository = FotMobRepository(writer=writer, batch_size=50)
    repository.preload_manifest_index()
    queries_after_preload = len(writer.trino.queries)

    first = repository.latest_entity_attempt("match", 42)
    assert first is not None
    assert first["status"] == ManifestStatus.SCHEMA_DRIFT.value
    assert first["run_id"] == "run-1"
    # Returned dict must be a copy so mutating it does not corrupt the cache.
    first["status"] = "mutated"
    assert repository.latest_entity_attempt("match", 42)["status"] == ManifestStatus.SCHEMA_DRIFT.value
    assert repository.latest_entity_attempt("match", 43)["error_code"] == "source_data_not_found"
    assert repository.latest_entity_attempt("match", 999) is None
    assert len(writer.trino.queries) == queries_after_preload

    # Pending and flushed failure commits update the attempt index with no reads.
    repository.record(
        _commit(
            run_id="run-3",
            target_type="match",
            entity_id="42",
            target_key="https://example/match/42",
            status=ManifestStatus.RETRYABLE_FAILURE,
            error_code="timeout",
            completed_at=datetime(2026, 7, 10, 3, 0, 0),
        )
    )
    assert repository.latest_entity_attempt("match", 42)["run_id"] == "run-3"
    repository.flush()
    queries_after_flush = len(writer.trino.queries)
    after_flush = repository.latest_entity_attempt("match", 42)
    assert after_flush is not None
    assert after_flush["status"] == ManifestStatus.RETRYABLE_FAILURE.value
    assert after_flush["run_id"] == "run-3"
    assert len(writer.trino.queries) == queries_after_flush

    # Aborted attempts also stay visible via _index_committed without Trino reads.
    repository.record(
        _commit(
            run_id="run-4",
            target_type="match",
            entity_id="44",
            target_key="https://example/match/44",
            status=ManifestStatus.SUCCESS,
            completed_at=datetime(2026, 7, 10, 4, 0, 0),
        )
    )
    repository.abort("sigterm")
    queries_after_abort = len(writer.trino.queries)
    aborted = repository.latest_entity_attempt("match", 44)
    assert aborted is not None
    assert aborted["status"] == ManifestStatus.INTERRUPTED.value
    assert aborted["run_id"] == "run-4"
    assert len(writer.trino.queries) == queries_after_abort

    # Explicit run_id still queries Trino as before.
    specific = repository.latest_entity_attempt("match", 42, run_id="specific-run")
    assert specific is not None
    assert specific["run_id"] == "specific-run"
    assert len(writer.trino.queries) == queries_after_abort + 1


@pytest.mark.parametrize(
    "columns",
    [
        {"competition_id": "varchar", "probe_attempt_count": "integer"},
        ["competition_id", "PROBE_ATTEMPT_COUNT"],
    ],
)
def test_ensure_schema_skips_probe_attempt_count_alter_when_column_exists(columns):
    writer = ViewWriter()
    writer.trino.columns = columns

    FotMobRepository(writer=writer).ensure_schema()

    assert len(writer.trino.sql) == 3
    assert not any("ADD COLUMN IF NOT EXISTS probe_attempt_count" in sql for sql in writer.trino.sql)


def test_ensure_schema_invalidates_column_cache_when_migrating_probe_attempt_count():
    writer = ViewWriter()
    writer.trino._column_cache = {
        ("bronze", "fotmob_competition_scope_observations"): {"competition_id": "varchar"},
        ("bronze", "fotmob_matches"): {"match_id": "varchar"},
    }

    FotMobRepository(writer=writer).ensure_schema()

    assert len(writer.trino.sql) == 4
    assert ("bronze", "fotmob_competition_scope_observations") not in writer.trino._column_cache
    assert ("bronze", "fotmob_matches") in writer.trino._column_cache


def test_min_flush_interval_defers_auto_flush_and_paces_explicit_flush():
    from contextlib import contextmanager

    for bad in (-1, -0.01, True, False, float("nan"), float("inf"), "5"):
        if bad is False:
            with pytest.raises(ValueError, match="min_flush_interval_s"):
                FotMobRepository(writer=RecordingWriter(), min_flush_interval_s=bad)
        else:
            with pytest.raises(ValueError, match="min_flush_interval_s"):
                FotMobRepository(writer=RecordingWriter(), min_flush_interval_s=bad)

    now = [100.0]
    events = []
    guard_active = [False]

    def fake_clock():
        return now[0]

    def fake_sleep(seconds):
        assert not guard_active[0], "must never sleep while holding write_guard"
        events.append(("sleep", round(seconds, 3)))
        now[0] += seconds

    @contextmanager
    def fake_guard():
        guard_active[0] = True
        events.append(("guard_enter", round(now[0], 3)))
        try:
            yield object()
        finally:
            guard_active[0] = False
            events.append(("guard_exit", round(now[0], 3)))

    class TimedWriter(RecordingWriter):
        def write_dataframe(self, df, **kwargs):
            # Simulate a 5s Trino write so cooldown starts at write completion.
            now[0] += 5.0
            return super().write_dataframe(df, **kwargs)

    writer = TimedWriter()
    repo = FotMobRepository(
        writer=writer,
        batch_size=1,
        max_buffered_rows=3,
        write_guard=fake_guard,
        min_flush_interval_s=65.0,
        clock=fake_clock,
        sleep=fake_sleep,
    )

    row_a = {"competition_id": "47", "source_season_key": "2026", "match_id": "1"}
    row_b = {"competition_id": "47", "source_season_key": "2026", "match_id": "2"}
    row_c = {"competition_id": "47", "source_season_key": "2026", "match_id": "3"}
    other_row = {"team_id": "10", "member_type": "player", "member_id": "7", "snapshot_date": "2026-07-11"}

    # First commit flushes immediately at t=100 -> finishes at t=105 (manifest at t=110).
    assert repo.commit(
        _commit(target_key="m1", content_hash="1" * 64),
        [TableRows("fotmob_matches", [row_a], "matches")],
    )
    assert len(writer.calls) == 2
    assert not any(kind == "sleep" for kind, _ in events)

    # At t=120 (only 15s since fotmob_matches completed at 105), auto-flush defers with NO sleep.
    now[0] = 120.0
    assert repo.commit(
        _commit(target_key="m2", content_hash="2" * 64),
        [TableRows("fotmob_matches", [row_b], "matches")],
    ) == []
    assert len(writer.calls) == 2
    assert not any(kind == "sleep" for kind, _ in events)

    # Explicit flush sleeps remaining 50s (65 - (120 - 105)) BEFORE entering write_guard.
    assert repo.flush()
    assert ("sleep", 50.0) in events
    sleep_idx = events.index(("sleep", 50.0))
    assert events[sleep_idx + 1][0] == "guard_enter"
    assert len(writer.calls) == 4

    # Disjoint table flushes immediately without waiting for fotmob_matches cooldown.
    disjoint_start = len(events)
    assert repo.commit(
        _commit(target_type="team", entity_id="10", target_key="t1", content_hash="3" * 64),
        [TableRows("fotmob_squad_snapshots", [other_row], "squad_snapshots")],
    )
    assert not any(kind == "sleep" for kind, _ in events[disjoint_start:])

    # Manifest-only flush never waits on physical-table cooldowns.
    manifest_start = len(events)
    assert repo.commit(_commit(target_key="m-only", content_hash="4" * 64, status=ManifestStatus.NOT_AVAILABLE))
    assert not any(kind == "sleep" for kind, _ in events[manifest_start:])

    # max_buffered_rows cannot be deferred: it flushes and sleeps outside write_guard.
    max_start = len(events)
    assert repo.commit(
        _commit(target_key="m3", content_hash="5" * 64),
        [TableRows("fotmob_matches", [row_a, row_b, row_c], "matches")],
    )
    assert any(kind == "sleep" for kind, _ in events[max_start:])

    # Emergency flush(respect_min_interval=False) never sleeps.
    assert repo.commit(
        _commit(target_key="m4", content_hash="6" * 64),
        [TableRows("fotmob_matches", [row_c], "matches")],
    ) == []
    salvage_start = len(events)
    assert repo.flush(respect_min_interval=False)
    assert not any(kind == "sleep" for kind, _ in events[salvage_start:])

    # Once cooldown has elapsed, commit() auto-flushes again with no sleep.
    now[0] += 70.0
    after_start = len(events)
    assert repo.commit(
        _commit(target_key="m5", content_hash="7" * 64),
        [TableRows("fotmob_matches", [row_c], "matches")],
    )
    assert not any(kind == "sleep" for kind, _ in events[after_start:])


def test_latest_match_source_does_not_poison_index_on_transient_trino_error():
    from scrapers.fotmob.repository import PARSER_VERSION

    calls = [0]

    class FlakyTrino:
        def table_exists(self, _schema, _table):
            return True

        def execute_query(self, _sql):
            calls[0] += 1
            if calls[0] == 1:
                raise RuntimeError("transient Trino timeout")
            columns = (*FotMobRepository._READ_COLUMNS, "target_type")
            values = {col: None for col in columns}
            values.update(
                target_key="https://www.fotmob.com/api/data/matchDetails?matchId=99",
                target_type="match",
                parser_version=PARSER_VERSION,
                status="success",
                fetched_at="2026-10-20T12:00:00+00:00",
                completed_at="2026-10-20T12:00:01+00:00",
                capabilities_json='{"source_observed_at": "2026-10-20T12:00:00+00:00"}',
            )
            return [tuple(values[col] for col in columns)]

    writer = RecordingWriter()
    writer._get_trino_manager = lambda: FlakyTrino()
    repo = FotMobRepository(writer=writer)

    with pytest.raises(RuntimeError, match="transient Trino timeout"):
        repo.latest_match_source("https://www.fotmob.com/api/data/matchDetails?matchId=99")
    assert repo._match_source_index is None

    found = repo.latest_match_source("https://www.fotmob.com/api/data/matchDetails?matchId=99")
    assert found is not None and found["status"] == "success"


def test_compact_manifest_view_mapping_semantics():
    from scrapers.fotmob.repository import _MANIFEST_READ_COLUMNS, _CompactManifestView

    values = tuple(f"v_{col}" for col in _MANIFEST_READ_COLUMNS)
    view = _CompactManifestView(values)

    assert len(view) == len(_MANIFEST_READ_COLUMNS)
    assert "run_id" not in view
    assert view["target_key"] == "v_target_key"
    assert view.get("run_id", "fallback") == "fallback"
    assert view.get("nonexistent", 123) == 123
    with pytest.raises(KeyError):
        _ = view["run_id"]
    with pytest.raises(KeyError):
        _ = view["nonexistent"]
    assert list(view) == list(_MANIFEST_READ_COLUMNS)

    expected_dict = dict(zip(_MANIFEST_READ_COLUMNS, values))
    assert view == expected_dict
    assert view != {**expected_dict, "extra": 1}

    view.set_run_id("wave-99")
    assert "run_id" in view
    assert view["run_id"] == "wave-99"
    assert len(view) == len(_MANIFEST_READ_COLUMNS) + 1
    assert list(view) == [*_MANIFEST_READ_COLUMNS, "run_id"]
    assert view == {**expected_dict, "run_id": "wave-99"}


def test_extract_source_observed_at_us_matches_source_order_key():
    from scrapers.fotmob.repository import (
        _TS_MISSING,
        _dt_to_us,
        _evidence_datetime,
        _extract_source_observed_at_us,
        _source_order_key,
    )

    samples = [
        '{"source_observed_at":"2026-12-23T08:15:30+00:00"}',
        '{"a":1,"source_observed_at":"2026-12-23T11:15:30+03:00","b":2}',
        '{"source_observed_at": "2026-12-23T08:15:30Z"}',
        '{"source_observed_at": null}',
        '{"source_observed_at": "\\u0032\\u0030\\u0032\\u0036-12-23T08:15:30Z"}',
        '{"nested":{"source_observed_at":"2026-01-01T00:00:00Z"},"flag":true}',
        '{"nested":{"x":1},"source_observed_at":"2026-12-23T08:15:30Z"}',
        '{"source_observed_at":"not-a-date"}',
        '{"source_observed_at":"2026-12-23T08:15:30Z"',  # invalid truncated JSON
        "{}",
        "",
        None,
        {"source_observed_at": "2026-12-23T08:15:30Z"},
    ]
    extracted = []
    for raw in samples:
        us = _extract_source_observed_at_us(raw)
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
            obs = _evidence_datetime(parsed.get("source_observed_at")) if isinstance(parsed, dict) else None
        except Exception:
            obs = None
        expected_us = _dt_to_us(obs)
        assert us == expected_us, f"Mismatch for {raw!r}: {us} != {expected_us}"
        if obs is not None:
            key = _source_order_key({"capabilities_json": raw})
            assert key == obs.isoformat(sep=" ", timespec="microseconds")
        extracted.append(us)
    assert extracted[0] == extracted[1] == extracted[2] == extracted[4] == extracted[6] == extracted[12]
    assert extracted[3] == _TS_MISSING
    assert extracted[5] == _TS_MISSING
    assert extracted[7] == _TS_MISSING
    assert extracted[8] == _TS_MISSING


def test_service_preload_target_types_wiring_and_legacy_fallback():
    from unittest.mock import MagicMock
    from scrapers.fotmob.service import FotMobIngestService

    class LegacyRepo:
        def ensure_schema(self):
            pass

        def preload_manifest_index(self):
            self.called = True

    legacy = LegacyRepo()
    FotMobIngestService(
        transport=MagicMock(),
        repository=legacy,
        preload_target_types=("transfers_page",),
    )
    assert legacy.called is True

    class ScopedRepo:
        def ensure_schema(self):
            pass

        def preload_manifest_index(self, run_id=None, *, target_types=None):
            self.calls.append((run_id, tuple(target_types) if target_types is not None else None))

        def __init__(self):
            self.calls = []

    scoped = ScopedRepo()
    FotMobIngestService(
        transport=MagicMock(),
        repository=scoped,
        preload_target_types=("all_leagues", "transfers_page"),
    )
    assert scoped.calls == [(None, ("all_leagues", "transfers_page"))]
