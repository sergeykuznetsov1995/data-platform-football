import inspect
import json
import re
import sqlite3
import uuid
from datetime import datetime, timezone

import pytest

from scrapers.fbref.control import (
    CompetitionRegistryEntry,
    ControlStore,
    FrontierProvenance,
    FrontierTarget,
    SeasonRegistryEntry,
    StateConflict,
    TargetLease,
    make_frontier_provenance_id,
)
from scrapers.fbref.control.migrations import MIGRATIONS


class FakeCursor:
    def __init__(self, handler):
        self.handler = handler
        self.rows = []
        self.rowcount = 0
        self.description = None
        self.executions = []

    def execute(self, sql, params=None):
        normalized = " ".join(sql.split())
        self.executions.append((normalized, params))
        if normalized.startswith((
            "SELECT pg_advisory_xact_lock_shared(%s)",
            "SELECT target_id FROM fbref_control.page_scope_summary ",
            "SELECT fbref_control.refresh_page_scope_summary(",
            "SELECT target_id FROM fbref_control.page_frontier WHERE target_id = ANY(",
        )):
            self.rows, self.rowcount = [], 0
        else:
            self.rows, self.rowcount = self.handler(normalized, params)

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def close(self):
        pass


class FakeConnection:
    def __init__(self, handler):
        self.fake_cursor = FakeCursor(handler)
        self.committed = False
        self.rolled_back = False

    def cursor(self, **_kwargs):
        return self.fake_cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        pass


class FakeFactory:
    def __init__(self, handler):
        self.handler = handler
        self.connections = []

    def __call__(self, _dsn):
        connection = FakeConnection(self.handler)
        self.connections.append(connection)
        return connection


def make_store(handler):
    factory = FakeFactory(handler)
    return (
        ControlStore(
            "postgresql://airflow:pw@postgres/airflow",
            connection_factory=factory,
        ),
        factory,
    )


def competition_entry(index, *, gender="male", crawl_state=None, metadata=None):
    return CompetitionRegistryEntry(
        competition_id=str(index),
        canonical_url=f"https://fbref.com/en/comps/{index}/Competition-{index}",
        name=f"Competition {index}",
        gender=gender,
        classification="domestic_league",
        crawl_state=crawl_state,
        metadata={} if metadata is None else metadata,
    )


def test_v8_is_append_only_schema_for_provenance_aliases_and_cancellation():
    assert tuple(migration.version for migration in MIGRATIONS) == tuple(
        range(1, 17)
    )
    migration = next(item for item in MIGRATIONS if item.version == 8)
    assert migration.version == 8
    ddl = "\n".join(migration.statements).lower()

    assert "fbref_control.frontier_provenance" in ddl
    assert "unique nulls not distinct" in ddl
    assert "carried_competition_id, carried_season_id" in ddl
    assert "before update or delete" in ddl
    assert "frontier provenance is append-only" in ddl
    assert "fbref_control.season_alias" in ddl
    assert "season_registry_one_current_idx" in ddl
    assert "where present and lifecycle_state = 'present' and is_current" in ddl
    dedupe = "control_migration_v8_current_dedupe"
    unique_index = "create unique index if not exists season_registry_one_current_idx"
    assert ddl.index(dedupe) < ddl.index(unique_index)
    assert "order by last_seen_at desc, first_seen_at desc" in ddl
    assert "season_id desc" in ddl
    assert "'reason', 'duplicate_present_current_season'" in ddl
    assert "set is_current = false" in ddl
    assert "delete from fbref_control.season_registry" not in ddl
    assert "registry_reconciliation_override" in ddl
    assert "registry override is append-only" in ddl
    assert "'claimed', 'succeeded', 'failed', 'expired', 'cancelled'" in ddl
    assert "fetch_attempt_unprocessed_raw_idx" in ddl
    assert "observation_processing_version_idx" in ddl


def test_v9_adds_singleton_expiring_publication_generation_lock():
    migration = next(item for item in MIGRATIONS if item.version == 9)
    ddl = "\n".join(migration.statements).lower()

    assert migration.name == "publication_generation_lock"
    assert "fbref_control.publication_lock" in ddl
    assert "source text primary key" in ddl
    assert "owner_run_id uuid not null" in ddl
    assert "references fbref_control.crawl_run" in ddl
    assert "expires_at timestamptz not null" in ddl
    assert "released_at timestamptz" in ddl
    assert "publication_lock_expiry_idx" in ddl


def test_v10_adds_typed_persistent_http_metering_evidence():
    migration = next(item for item in MIGRATIONS if item.version == 10)
    ddl = "\n".join(migration.statements).lower()

    assert migration.name == "persistent_http_metering"
    assert "clearance_session_page_accounting" in ddl
    assert "reservation_id uuid primary key" in ddl
    assert "attempt_id uuid not null unique" in ddl
    assert "provider_billed_bytes bigint not null" in ddl
    assert "evidence_sha256 text not null" in ddl
    assert "clearance_session_tail_reservation" in ddl
    assert "status in ('reserved', 'settled', 'aborted')" in ddl
    assert "authoritative_provider_bytes =" in ddl
    assert "page_provider_bytes + tail_provider_bytes" in ddl


def test_replay_pipeline_metrics_are_derived_and_atomically_anchored():
    run_id = str(uuid.uuid4())
    source_run_id = str(uuid.uuid4())
    updates = []

    def handler(sql, params):
        if sql.startswith(
            "SELECT status, run_type, metadata FROM fbref_control.crawl_run"
        ):
            return (
                [
                    {
                        "status": "running",
                        "run_type": "replay",
                        "metadata": {
                            "acceptance_replay": True,
                            "acceptance_replay_source_run_id": source_run_id,
                            "acceptance_trino_schema": "acceptance_seq",
                            "acceptance_persistence_mode": "sequential",
                        },
                    }
                ],
                1,
            )
        if sql.startswith("SELECT target.target_id"):
            assert params == (source_run_id,)
            return (
                [
                    {
                        "target_id": "fbref:match:m1",
                        "match_id": "m1",
                    },
                    {
                        "target_id": "fbref:match:m2",
                        "match_id": "m2",
                    },
                ],
                2,
            )
        if sql.startswith("UPDATE fbref_control.crawl_run"):
            updates.append(json.loads(params[0]))
            return ([], 1)
        raise AssertionError(sql)

    store, factory = make_store(handler)

    anchored = store.record_replay_pipeline_metrics(
        run_id,
        schema="acceptance_seq",
        mode="sequential",
        elapsed_seconds=12.5,
        statement_counts={"execute": 100, "execute_committing": 20},
    )

    assert anchored["control_run_id"] == run_id
    assert anchored["match_count"] == 2
    assert len(anchored["match_keys_sha256"]) == 64
    assert len(anchored["artifact_sha256"]) == 64
    stored = {key: value for key, value in anchored.items() if key != "idempotent"}
    assert updates == [{"pipeline_run_metrics": stored}]
    assert factory.connections[0].committed is True


def test_publication_lock_acquire_is_retry_idempotent_and_owner_fenced():
    owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    inserted = True

    def handler(sql, params):
        if sql.startswith("SELECT waiter.run_id AS priority_owner"):
            return [], 0
        nonlocal inserted
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith("SELECT status FROM fbref_control.crawl_run"):
            return ([{"status": "running"}], 1)
        if sql.startswith("INSERT INTO fbref_control.publication_lock"):
            rowcount = int(inserted)
            inserted = False
            return ([], rowcount)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        raise AssertionError(sql)

    store, _ = make_store(handler)
    first = store.acquire_publication_lock(
        owner, dag_id="dag_ingest_fbref"
    )
    retried = store.acquire_publication_lock(
        owner, dag_id="dag_ingest_fbref"
    )

    assert first["acquired"] is True
    assert first["idempotent"] is False
    assert retried["acquired"] is False
    assert retried["idempotent"] is True


def test_publication_lock_rejects_an_active_different_owner():
    contender = str(uuid.uuid4())
    active_owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT waiter.run_id AS priority_owner"):
            return [], 0
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith("SELECT status FROM fbref_control.crawl_run"):
            return ([{"status": "running"}], 1)
        if sql.startswith("INSERT INTO fbref_control.publication_lock"):
            return ([], 0)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": active_owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if "metadata ->> 'airflow_run_id'" in sql:
            return ([{"airflow_run_id": None}], 1)
        raise AssertionError(sql)

    store, _ = make_store(handler)
    with pytest.raises(StateConflict, match="locked by another"):
        store.acquire_publication_lock(
            contender, dag_id="dag_backfill_fbref"
        )


def test_publication_lock_takes_over_terminal_airflow_owner_and_records_evidence():
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT waiter.run_id AS priority_owner"):
            return [], 0
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith("SELECT status FROM fbref_control.crawl_run"):
            return ([{"status": "running"}], 1)
        if sql.startswith("INSERT INTO fbref_control.publication_lock"):
            return ([], 0)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if "metadata ->> 'airflow_run_id'" in sql:
            return ([{"airflow_run_id": airflow_run_id}], 1)
        if "FROM public.dag_run" in sql:
            assert params == ("dag_ingest_fbref", airflow_run_id)
            return ([{"state": "failed"}], 1)
        if "FROM public.task_instance" in sql:
            return ([], 0)
        if sql.startswith("UPDATE fbref_control.publication_lock"):
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": contender,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                    }
                ],
                1,
            )
        raise AssertionError(sql)

    store, factory = make_store(handler)
    result = store.acquire_publication_lock(
        contender, dag_id="dag_ingest_fbref"
    )

    executions = factory.connections[0].fake_cursor.executions
    kinds = [sql for sql, _params in executions]
    fence_index = kinds.index(
        next(
            sql
            for sql in kinds
            if sql.startswith("SELECT pg_advisory_xact_lock")
        )
    )
    metadata_index = kinds.index(
        next(sql for sql in kinds if "metadata ->> 'airflow_run_id'" in sql)
    )
    dag_run_index = kinds.index(
        next(sql for sql in kinds if "FROM public.dag_run" in sql)
    )
    task_index = kinds.index(
        next(sql for sql in kinds if "FROM public.task_instance" in sql)
    )
    update_index = kinds.index(
        next(
            sql
            for sql in kinds
            if sql.startswith("UPDATE fbref_control.publication_lock")
        )
    )
    assert fence_index < metadata_index < dag_run_index < task_index < update_index

    takeover = {
        "reason": "airflow_owner_terminal",
        "previous_owner_run_id": owner,
        "previous_owner_dag_id": "dag_ingest_fbref",
        "previous_airflow_run_id": airflow_run_id,
        "previous_airflow_state": "failed",
    }
    update_params = next(
        params
        for sql, params in executions
        if sql.startswith("UPDATE fbref_control.publication_lock")
    )
    assert update_params == (
        contender,
        "dag_ingest_fbref",
        18 * 60 * 60,
        json.dumps({"takeover": takeover}, sort_keys=True, separators=(",", ":")),
        "fbref",
    )
    assert json.loads(update_params[3])["takeover"] == takeover
    assert result["acquired"] is True
    assert result["idempotent"] is False
    assert str(result["owner_run_id"]) == contender
    assert factory.connections[0].committed is True


@pytest.mark.parametrize(
    "evidence",
    [
        "missing_airflow_run_id",
        "missing_dag_run",
        "dag_run_still_running",
        "task_instance_still_running",
    ],
)
def test_publication_lock_takeover_fails_closed_without_exact_airflow_evidence(
    evidence,
):
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT waiter.run_id AS priority_owner"):
            return [], 0
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith("SELECT status FROM fbref_control.crawl_run"):
            return ([{"status": "running"}], 1)
        if sql.startswith("INSERT INTO fbref_control.publication_lock"):
            return ([], 0)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if "metadata ->> 'airflow_run_id'" in sql:
            if evidence == "missing_airflow_run_id":
                return ([{"airflow_run_id": None}], 1)
            return ([{"airflow_run_id": "manual__2026-11-12"}], 1)
        if "FROM public.dag_run" in sql:
            if evidence == "missing_dag_run":
                return ([], 0)
            if evidence == "dag_run_still_running":
                return ([{"state": "running"}], 1)
            return ([{"state": "failed"}], 1)
        if "FROM public.task_instance" in sql:
            if evidence == "task_instance_still_running":
                return ([{"run_id": owner}], 1)
            return ([], 0)
        raise AssertionError(sql)

    store, factory = make_store(handler)
    with pytest.raises(StateConflict, match="locked by another"):
        store.acquire_publication_lock(
            contender, dag_id="dag_ingest_fbref"
        )

    assert factory.connections[0].rolled_back is True
    executions = factory.connections[0].fake_cursor.executions
    assert not any(
        sql.startswith("UPDATE fbref_control.publication_lock")
        for sql, _params in executions
    )
    if evidence == "missing_airflow_run_id":
        assert not any("FROM public." in sql for sql, _params in executions)


def test_publication_lock_queued_contender_waits_behind_the_head_despite_terminal_owner():
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    other_waiter = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith(
            "SELECT status, run_type FROM fbref_control.crawl_run"
        ):
            return ([{"status": "running", "run_type": "current"}], 1)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if sql.startswith("INSERT INTO fbref_control.publication_waiter"):
            return ([], 1)
        if sql.startswith("SELECT waiter.run_id FROM fbref_control.publication_waiter"):
            return ([{"run_id": other_waiter}], 1)
        raise AssertionError(sql)

    store, factory = make_store(handler)
    result = store.acquire_publication_lock(
        contender, dag_id="dag_ingest_fbref", queue=True
    )

    assert result == {"acquired": False, "queued": True}
    executions = factory.connections[0].fake_cursor.executions
    assert not any(
        "metadata ->> 'airflow_run_id'" in sql or "FROM public." in sql
        for sql, _params in executions
    )
    assert not any(
        sql.startswith("UPDATE fbref_control.publication_lock")
        for sql, _params in executions
    )


def test_publication_lock_queue_head_takes_over_terminal_airflow_owner():
    owner = str(uuid.uuid4())
    contender = str(uuid.uuid4())
    airflow_run_id = "manual__2026-11-12T00:00:00+00:00"
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT pg_advisory_xact_lock"):
            return ([{"pg_advisory_xact_lock": None}], 1)
        if sql.startswith(
            "SELECT status, run_type FROM fbref_control.crawl_run"
        ):
            return ([{"status": "running", "run_type": "current"}], 1)
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if sql.startswith("INSERT INTO fbref_control.publication_waiter"):
            return ([], 1)
        if sql.startswith("SELECT waiter.run_id FROM fbref_control.publication_waiter"):
            return ([{"run_id": contender}], 1)
        if sql.startswith("INSERT INTO fbref_control.publication_lock"):
            return ([], 0)
        if "metadata ->> 'airflow_run_id'" in sql:
            return ([{"airflow_run_id": airflow_run_id}], 1)
        if "FROM public.dag_run" in sql:
            return ([{"state": "failed"}], 1)
        if "FROM public.task_instance" in sql:
            return ([], 0)
        if sql.startswith("UPDATE fbref_control.publication_lock"):
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": contender,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                    }
                ],
                1,
            )
        if sql.startswith("DELETE FROM fbref_control.publication_waiter"):
            return ([], 1)
        raise AssertionError(sql)

    store, factory = make_store(handler)
    result = store.acquire_publication_lock(
        contender, dag_id="dag_ingest_fbref", queue=True
    )

    assert result["acquired"] is True
    assert result["idempotent"] is False
    assert str(result["owner_run_id"]) == contender
    executions = factory.connections[0].fake_cursor.executions
    update_params = next(
        params
        for sql, params in executions
        if sql.startswith("UPDATE fbref_control.publication_lock")
    )
    assert json.loads(update_params[3])["takeover"] == {
        "reason": "airflow_owner_terminal",
        "previous_owner_run_id": owner,
        "previous_owner_dag_id": "dag_ingest_fbref",
        "previous_airflow_run_id": airflow_run_id,
        "previous_airflow_state": "failed",
    }
    assert (
        "DELETE FROM fbref_control.publication_waiter WHERE source=%s AND run_id=%s"
        in [sql for sql, _params in executions]
    )


def test_publication_lock_release_is_exact_owner_only():
    owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT owner_run_id, released_at"):
            return ([{"owner_run_id": owner, "released_at": None}], 1)
        if sql.startswith("UPDATE fbref_control.publication_lock"):
            return ([{"released_at": now}], 1)
        raise AssertionError(sql)

    store, _ = make_store(handler)
    released = store.release_publication_lock(owner)

    assert released["released"] is True
    assert released["idempotent"] is False
    assert released["released_at"] == now


def test_publication_lock_renew_requires_the_active_exact_owner():
    owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if sql.startswith("SELECT owner_run_id, released_at"):
            return (
                [
                    {
                        "owner_run_id": owner,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if sql.startswith("UPDATE fbref_control.publication_lock"):
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": owner,
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                    }
                ],
                1,
            )
        raise AssertionError(sql)

    store, _ = make_store(handler)
    renewed = store.renew_publication_lock(owner)

    assert renewed["owner_run_id"] == owner


def test_publication_writer_assertion_requires_active_exact_owner():
    owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return (
            [
                {
                    "source": "fbref",
                    "owner_run_id": uuid.UUID(owner),
                    "owner_dag_id": "dag_ingest_fbref",
                    "acquired_at": now,
                    "expires_at": now,
                    "released_at": None,
                    "active": True,
                }
            ],
            1,
        )

    store, _ = make_store(handler)
    lock = store.assert_publication_lock_owner(owner)

    assert lock["owner_run_id"] == owner
    assert lock["active"] is True
    assert captured["params"] == ("fbref",)
    assert "expires_at > clock_timestamp()" in captured["sql"]
    assert "released_at IS NULL" in captured["sql"]


def test_publication_guard_holds_row_fence_through_external_write():
    owner = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    executions = []

    def handler(sql, params):
        executions.append((sql, params))
        return (
            [
                {
                    "source": "fbref",
                    "owner_run_id": uuid.UUID(owner),
                    "owner_dag_id": "dag_ingest_fbref",
                    "acquired_at": now,
                    "expires_at": now,
                    "released_at": None,
                    "active": True,
                }
            ],
            1,
        )

    store, factory = make_store(handler)
    external_write_completed = False
    with store.guard_publication_lock(owner) as lock:
        assert lock["owner_run_id"] == owner
        assert factory.connections[0].committed is False
        external_write_completed = True

    assert external_write_completed is True
    assert factory.connections[0].committed is True
    fences = [(sql, params) for sql, params in executions if "FOR UPDATE" in sql]
    assert len(fences) == 1
    fence_sql, fence_params = fences[0]
    assert fence_params == ("fbref",)
    assert "expires_at > clock_timestamp()" in fence_sql
    assert "released_at IS NULL" in fence_sql
    assert executions[-1][0].startswith(
        "SELECT metadata ->> 'airflow_run_id' AS airflow_run_id"
    )
    assert executions[-1][1] == (owner,)


def test_publication_guard_rejects_owner_once_airflow_evidence_is_terminal():
    owner = str(uuid.uuid4())
    airflow_run_id = "scheduled__2026-11-11T21:07:00+00:00"
    now = datetime.now(timezone.utc)

    def handler(sql, params):
        if "FROM fbref_control.publication_lock" in sql and "FOR UPDATE" in sql:
            return (
                [
                    {
                        "source": "fbref",
                        "owner_run_id": uuid.UUID(owner),
                        "owner_dag_id": "dag_ingest_fbref",
                        "acquired_at": now,
                        "expires_at": now,
                        "released_at": None,
                        "active": True,
                    }
                ],
                1,
            )
        if "metadata ->> 'airflow_run_id'" in sql:
            return ([{"airflow_run_id": airflow_run_id}], 1)
        if "FROM public.dag_run" in sql:
            assert params == ("dag_ingest_fbref", airflow_run_id)
            return ([{"state": "failed"}], 1)
        if "FROM public.task_instance" in sql:
            return ([], 0)
        raise AssertionError(sql)

    store, factory = make_store(handler)
    with pytest.raises(StateConflict, match="terminal"):
        with store.guard_publication_lock(owner):
            raise AssertionError("a terminal owner must not receive a fence")

    assert factory.connections[0].rolled_back is True
    executions = factory.connections[0].fake_cursor.executions
    assert not any(
        sql.startswith("UPDATE fbref_control.publication_lock")
        or sql.startswith("DELETE FROM fbref_control.publication_waiter")
        for sql, _params in executions
    )


@pytest.mark.parametrize(
    ("lock", "run_id"),
    [
        (None, "11111111-1111-4111-8111-111111111111"),
        (
            {
                "owner_run_id": uuid.UUID("22222222-2222-4222-8222-222222222222"),
                "released_at": None,
                "active": True,
            },
            "33333333-3333-4333-8333-333333333333",
        ),
        (
            {
                "owner_run_id": uuid.UUID("44444444-4444-4444-8444-444444444444"),
                "released_at": datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
                "active": False,
            },
            None,
        ),
        (
            {
                "owner_run_id": uuid.UUID("55555555-5555-4555-8555-555555555555"),
                "released_at": None,
                "active": False,
            },
            None,
        ),
    ],
)
def test_publication_writer_assertion_fails_closed(lock, run_id):
    owner = str(lock["owner_run_id"]) if run_id is None else run_id

    def handler(_sql, _params):
        return ([] if lock is None else [lock]), int(lock is not None)

    store, _ = make_store(handler)
    with pytest.raises(StateConflict, match="not owned"):
        store.assert_publication_lock_owner(owner)


def test_publication_scope_exports_aliases_and_fail_closed_male_eligibility():
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [
            {
                "source_competition_id": "9",
                "source_season_id": "2425",
                "canonical_season_id": "2024-2025",
                "scope_kind": "alias",
                "eligible_male": True,
            }
        ], 1

    store, _ = make_store(handler)

    rows = store.list_publication_scope()

    assert rows[0]["canonical_season_id"] == "2024-2025"
    sql = captured["sql"]
    assert "fbref_control.season_alias" in sql
    assert "competition.gender = 'male'" in sql
    assert "competition.lifecycle_state IN ( 'present', 'missing_once' )" in sql
    assert "season.lifecycle_state = 'present'" in sql
    assert "AS eligible_male" in sql
    assert captured["params"] == ("fbref",)


def test_provenance_identity_preserves_many_scopes_for_same_edge():
    installed = {}
    executed = []

    def handler(sql, params):
        executed.append(sql)
        if "INSERT INTO fbref_control.frontier_provenance" in sql:
            key = (
                params[1],
                params[2],
                params[3],
                params[4],
                params[5],
                params[6],
                params[7],
            )
            installed.setdefault(
                key,
                {
                    "provenance_id": params[0],
                    "carried_competition_id": params[4],
                    "carried_season_id": params[5],
                    "logical_refresh_id": params[8],
                    "metadata": json.loads(params[9]),
                },
            )
            return [], 1
        if "SELECT provenance_id, carried_competition_id" in sql:
            return [dict(installed[tuple(params)])], 1
        raise AssertionError(sql)

    store, _ = make_store(handler)
    refresh_id = str(uuid.uuid4())
    common = {
        "parent_target_id": "fbref:player:global-parent",
        "child_target_id": "fbref:player:global-child",
        "relation": "page_link:player",
        "parent_content_hash": "a" * 64,
        "parser_version": "discovery-v8",
        "logical_refresh_id": refresh_id,
        "metadata": {"child_page_kind": "player"},
    }
    first = store.record_frontier_provenance(
        FrontierProvenance(
            **common,
            carried_competition_id="9",
            carried_season_id="2025-2026",
        )
    )
    second = store.record_frontier_provenance(
        FrontierProvenance(
            **common,
            carried_competition_id="12",
            carried_season_id="2025-2026",
        )
    )
    repeated = store.record_frontier_provenance(
        FrontierProvenance(
            **{
                **common,
                "logical_refresh_id": str(uuid.uuid4()),
            },
            carried_competition_id="9",
            carried_season_id="2025-2026",
        )
    )

    assert first != second
    assert repeated == first
    assert len(installed) == 2
    assert any(
        "carried_competition_id, carried_season_id, parent_content_hash"
        in sql
        for sql in executed
    )
    assert any("IS NOT DISTINCT FROM" in sql for sql in executed)
    assert first == make_frontier_provenance_id(
        parent_target_id=common["parent_target_id"],
        child_target_id=common["child_target_id"],
        relation=common["relation"],
        carried_competition_id="9",
        carried_season_id="2025-2026",
        parent_content_hash=common["parent_content_hash"],
        parser_version=common["parser_version"],
    )


def test_frontier_discovery_batch_reuses_one_transaction_and_is_idempotent():
    installed_targets = {}
    installed_edges = {}

    def handler(sql, params):
        if "FROM fbref_control.page_frontier" in sql and "FOR UPDATE" in sql:
            target_id, canonical_url = params
            rows = [
                dict(row)
                for row in installed_targets.values()
                if row["target_id"] == target_id
                or row["canonical_url"] == canonical_url
            ]
            return rows, len(rows)
        if "INSERT INTO fbref_control.page_frontier" in sql:
            installed_targets[params[0]] = {
                "target_id": params[0],
                "source": params[1],
                "page_kind": params[2],
                "canonical_url": params[3],
                "source_ids": json.loads(params[4]),
                "state": "queued",
            }
            return [], 1
        if "INSERT INTO fbref_control.frontier_provenance" in sql:
            key = tuple(params[1:8])
            installed_edges.setdefault(key, {
                "provenance_id": params[0],
                "carried_competition_id": params[4],
                "carried_season_id": params[5],
                "logical_refresh_id": params[8],
                "metadata": json.loads(params[9]),
            })
            return [], 1
        if "SELECT provenance_id, carried_competition_id" in sql:
            return [dict(installed_edges[tuple(params)])], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    refresh_id = str(uuid.uuid4())
    targets = [
        FrontierTarget(
            target_id=f"fbref:player:{index:08d}",
            page_kind="player",
            canonical_url=f"https://fbref.com/en/players/{index:08d}/x",
            source_ids={"player_id": f"{index:08d}"},
            refresh_policy="monthly",
        )
        for index in reversed(range(50))
    ]
    edges = [
        FrontierProvenance(
            parent_target_id="fbref:match:parent",
            child_target_id=target.target_id,
            relation="page_link:player",
            carried_competition_id="9",
            carried_season_id="2025-2026",
            parent_content_hash="a" * 64,
            parser_version="discovery-v8",
            logical_refresh_id=refresh_id,
            metadata={"child_page_kind": "player"},
        )
        for target in reversed(targets)
    ]

    first = store.upsert_frontier_discovery_batch(
        targets=targets, provenance=edges
    )
    repeated = store.upsert_frontier_discovery_batch(
        targets=targets, provenance=edges
    )

    assert first == repeated == {"target_count": 50, "provenance_count": 50}
    assert len(factory.connections) == 2
    assert all(connection.committed for connection in factory.connections)
    assert len(installed_targets) == 50
    assert len(installed_edges) == 50
    for connection in factory.connections:
        executions = connection.fake_cursor.executions
        assert len(executions) == 204
        assert "FOR NO KEY UPDATE" in executions[0][0]
        assert "OR canonical_url = ANY" in executions[0][0]
        assert executions[0][1][1] == [target.canonical_url for target in sorted(targets, key=lambda t: t.target_id)]
        assert sum("SELECT fbref_control.refresh_page_scope_summary" in sql
                   for sql, _ in executions) == 1
        target_ids = [
            params[0]
            for sql, params in executions
            if "INSERT INTO fbref_control.page_frontier" in sql
        ]
        provenance_ids = [
            params[0]
            for sql, params in executions
            if "INSERT INTO fbref_control.frontier_provenance" in sql
        ]
        assert target_ids == sorted(target_ids)
        assert provenance_ids == sorted(provenance_ids)


def test_frontier_discovery_batch_rolls_back_a_late_identity_conflict():
    inserted = []

    def handler(sql, params):
        if "FROM fbref_control.page_frontier" in sql and "FOR UPDATE" in sql:
            if params[0] == "fbref:player:b":
                return [{
                    "target_id": "fbref:player:someone-else",
                    "source": "fbref",
                    "page_kind": "player",
                    "canonical_url": params[1],
                    "source_ids": {"player_id": "someone-else"},
                    "state": "queued",
                }], 1
            return [], 0
        if "INSERT INTO fbref_control.page_frontier" in sql:
            inserted.append(params[0])
            return [], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    targets = [
        FrontierTarget(
            target_id=f"fbref:player:{suffix}",
            page_kind="player",
            canonical_url=f"https://fbref.com/en/players/{suffix}/x",
            source_ids={"player_id": suffix},
            refresh_policy="monthly",
        )
        for suffix in ("b", "a")
    ]

    with pytest.raises(StateConflict, match="Canonical URL already belongs"):
        store.upsert_frontier_discovery_batch(targets=targets, provenance=[])

    assert inserted == ["fbref:player:a"]
    assert len(factory.connections) == 1
    assert factory.connections[0].rolled_back is True
    assert factory.connections[0].committed is False


def test_frontier_discovery_batch_rejects_unbounded_input_before_connecting():
    store, factory = make_store(lambda sql, params: ([], 0))
    target = FrontierTarget(
        target_id="fbref:player:a",
        page_kind="player",
        canonical_url="https://fbref.com/en/players/a/x",
        source_ids={"player_id": "a"},
        refresh_policy="monthly",
    )

    with pytest.raises(ValueError, match="target batch exceeds 1000"):
        store.upsert_frontier_discovery_batch(
            targets=[target] * 1001,
            provenance=[],
        )

    assert factory.connections == []


def test_lane_unprocessed_raw_includes_failed_source_runs_oldest_first():
    captured = {}
    raw = {
        "attempt_id": str(uuid.uuid4()),
        "run_id": str(uuid.uuid4()),
        "source_run_status": "failed",
        "source_run_type": "current",
        "target_id": "fbref:match:a071faa8",
        "logical_refresh_id": str(uuid.uuid4()),
        "content_hash": "b" * 64,
        "raw_manifest_key": "raw/fbref/example.json.zst",
        "page_kind": "match",
    }

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [raw], 1

    store, _ = make_store(handler)
    result = store.list_unprocessed_fetches(
        run_type="current",
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="stateful-v4",
        page_kinds=["match"],
        limit=10,
    )

    assert result == [raw]
    sql = captured["sql"]
    assert "source_run.status AS source_run_status" in sql
    assert "source_run.run_type AS source_run_type" in sql
    assert "source_run.status =" not in sql
    assert "source_run.run_type = %s" in sql
    assert "observed.parser_version = %s" in sql
    assert "observed.typed_parser_version = %s" in sql
    assert "observed.stateful_parser_version = %s" in sql
    # Raw never parsed successfully comes before parser-version lag (#2050).
    order_by = sql.split("ORDER BY ", 1)[1]
    assert order_by.startswith(
        "EXISTS ( SELECT 1 FROM fbref_control.observation_processing AS prior"
    )
    assert order_by.endswith(
        "), COALESCE( attempt.finished_at, attempt.started_at ), "
        "attempt.attempt_id LIMIT %s"
    )
    assert captured["params"] == (
        "fbref",
        "current",
        ["match"],
        ["match"],
        None,
        None,
        "page-v2",
        "typed-v3",
        "stateful-v4",
        "page-v2",
        "typed-v3",
        "stateful-v4",
        "page-v2",
        "typed-v3",
        "stateful-v4",
        "page-v2",
        "typed-v3",
        "stateful-v4",
        10,
    )


@pytest.mark.parametrize("run_type", ["replay", "publication", "unknown", ""])
def test_unprocessed_raw_recovery_rejects_unknown_lane_before_connecting(
    run_type,
):
    store, factory = make_store(lambda sql, params: ([], 0))

    with pytest.raises(ValueError, match="run_type must be current or backfill"):
        store.list_unprocessed_fetches(
            run_type=run_type,
            parser_version="page-v2",
            typed_parser_version="typed-v3",
            stateful_parser_version="stateful-v4",
        )

    assert factory.connections == []


def test_run_summary_rejects_unknown_recovery_lane():
    run_id = str(uuid.uuid4())

    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "manual"}], 1
        return [], 0

    store, factory = make_store(handler)

    with pytest.raises(
        StateConflict,
        match="crawl run_type must be current, backfill, replay, or publication",
    ):
        store.get_run_summary(run_id)

    assert factory.connections[0].rolled_back is True


def test_publication_summary_has_no_recovery_lane_but_remains_queryable():
    run_id = str(uuid.uuid4())
    raw_query = {}

    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "publication"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        if "AS global_sla_overdue_count" in sql:
            raw_query["params"] = params
            return [{
                "page_kind": "match",
                "run_count": 0,
                "lane_count": 0,
                "lane_sla_overdue_count": 0,
                "global_count": 2,
                "global_sla_overdue_count": 1,
                "run_oldest_raw_at": None,
                "lane_oldest_raw_at": None,
                "global_oldest_raw_at": datetime(
                    2026, 7, 14, 12, tzinfo=timezone.utc
                ),
            }], 1
        return [], 0

    store, _ = make_store(handler)

    summary = store.get_run_summary(run_id)

    assert summary["recovery_lane_run_type"] is None
    assert summary["lane_unprocessed_raw_count"] == 0
    assert summary["lane_unprocessed_raw_sla_overdue_count"] == 0
    assert summary["global_unprocessed_raw_count"] == 2
    assert summary["global_unprocessed_raw_sla_overdue_count"] == 1
    assert summary["unprocessed_raw_sla_overdue_count"] == 1
    assert raw_query["params"][:9] == (
        run_id,
        "[]",
        None,
        None,
        86_400,
        86_400,
        run_id,
        "[]",
        None,
    )


def test_run_fetch_selection_can_exclude_quarantined_before_limit():
    captured = {}
    run_id = str(uuid.uuid4())

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [], 0

    store, _ = make_store(handler)
    assert store.list_run_fetches(
        run_id,
        page_kinds=["season"],
        include_quarantined=False,
        limit=3,
    ) == []

    assert "frontier.state <> 'quarantined'" in captured["sql"]
    assert captured["params"][-2:] == (False, 3)

    assert store.list_run_fetches(
        run_id, page_kinds=["season"], limit=3
    ) == []
    assert captured["params"][-2:] == (True, 3)


def test_unprocessed_fetches_skip_only_provably_superseded_failed_observation():
    captured = {}

    def handler(sql, params):
        captured["sql"] = " ".join(sql.split())
        captured["params"] = params
        return [], 0

    store, _ = make_store(handler)
    assert store.list_unprocessed_fetches(
        run_type="current",
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="stateful-v4",
        page_kinds=["match"],
        limit=100,
    ) == []

    sql = captured["sql"]
    assert "failed_observed.status = 'failed'" in sql
    assert "newer_attempt.target_id = attempt.target_id" in sql
    assert "newer_attempt.lease_epoch > attempt.lease_epoch" in sql
    assert "newer_attempt.status = 'succeeded'" in sql
    assert "newer_observed.status = 'succeeded'" in sql
    assert "newer_observed.generic_status = 'succeeded'" in sql
    assert "newer_observed.typed_status IN ( 'succeeded', 'skipped' )" in sql
    assert "newer_observed.stateful_status IN ( 'succeeded', 'skipped' )" in sql
    assert "newer_observed.validation_status = 'succeeded'" in sql
    assert "newer_attempt.content_hash <> attempt.content_hash" not in sql
    # Exact parser triples are required for both the current failure and the
    # newer success. A different-version success must remain visible.
    assert captured["params"].count("page-v2") == 4
    assert captured["params"].count("typed-v3") == 4
    assert captured["params"].count("stateful-v4") == 4


def test_unprocessed_list_and_summary_use_the_same_superseded_rule():
    cohort = " ".join(inspect.getsource(ControlStore.list_unprocessed_fetches).split())
    summary = " ".join(inspect.getsource(ControlStore.get_run_summary).split())
    required = (
        "failed_observed.status = 'failed'",
        "newer_attempt.target_id = attempt.target_id",
        "newer_attempt.lease_epoch > attempt.lease_epoch",
        "newer_attempt.status = 'succeeded'",
        "newer_observed.status = 'succeeded'",
        "newer_observed.generic_status = 'succeeded'",
        "newer_observed.typed_status IN ( 'succeeded', 'skipped' )",
        "newer_observed.stateful_status IN ( 'succeeded', 'skipped' )",
        "newer_observed.validation_status = 'succeeded'",
    )

    for clause in required:
        assert clause in cohort
        assert clause in summary
    # This is what preserves A -> B -> A: chronology is the fenced lease
    # sequence, never a timestamp or a comparison of repeated content hashes.
    assert "newer_attempt.finished_at > attempt.finished_at" not in cohort
    assert "newer_attempt.content_hash <> attempt.content_hash" not in cohort
    assert "failed_observed.status <> 'succeeded'" not in cohort
    # #1332: only the newest successful raw of a target is recovery work.
    assert cohort.count("_LATEST_RAW_ATTEMPT_SQL") == 1
    assert summary.count("_LATEST_RAW_ATTEMPT_SQL") == 1


def test_unprocessed_list_and_summary_render_the_exact_latest_raw_predicate():
    """#1332: one shared newest-raw predicate guards selection and accounting."""
    from scrapers.fbref.control.store import _LATEST_RAW_ATTEMPT_SQL

    run_id = str(uuid.uuid4())
    expected = " ".join(_LATEST_RAW_ATTEMPT_SQL.split())
    queries = []

    def handler(sql, params):
        assert sql.count("%s") == len(params or ())
        queries.append((" ".join(sql.split()), params))
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        if "AS global_sla_overdue_count" in sql:
            return [{
                "page_kind": "match", "run_count": 0, "lane_count": 0,
                "lane_sla_overdue_count": 0, "global_count": 0,
                "global_sla_overdue_count": 0, "run_oldest_raw_at": None,
                "lane_oldest_raw_at": None, "global_oldest_raw_at": None,
                "lane_version_lag_count": 0, "global_version_lag_count": 0,
            }], 1
        return [], 0

    store, _ = make_store(handler)
    assert store.list_unprocessed_fetches(
        run_type="current",
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="stateful-v4",
        limit=10,
    ) == []
    assert len(queries) == 1
    store.get_run_summary(run_id)

    list_sql, list_params = queries[0]
    summary_sql, summary_params = next(
        (sql, params) for sql, params in queries
        if "AS global_sla_overdue_count" in sql
    )
    # The exact shared predicate, in the outer WHERE of both queries.
    assert expected in list_sql
    assert expected in summary_sql
    for sql in (list_sql, summary_sql):
        assert sql.index(expected) > sql.index(
            "attempt.content_hash IS NOT NULL"
        )
        assert sql.index(expected) < sql.index(
            "newer_attempt.status = 'succeeded'"
        )
    # The predicate takes no parameters: recovery signatures are unchanged.
    assert list_params[:2] == ("fbref", "current")
    assert list_params[-1] == 10
    assert len(list_params) == 19
    assert summary_params[:9] == (
        run_id,
        "[]",
        "current",
        "current",
        86_400,
        86_400,
        run_id,
        "[]",
        "current",
    )


def _faithful_recovery_visibility(
    *, old_status, newer, requested=("page-v2", "typed-v3", "stateful-v4")
):
    """Tiny in-memory copy of the SQL contract for adversarial fixtures."""

    if old_status != "failed":
        return True
    for item in newer:
        complete = (
            item["lease_epoch"] > 1
            and item["attempt_status"] == "succeeded"
            and item["versions"] == requested
            and item["status"] == "succeeded"
            and item["generic_status"] == "succeeded"
            and item["typed_status"] in {"succeeded", "skipped"}
            and item["stateful_status"] in {"succeeded", "skipped"}
            and item["validation_status"] == "succeeded"
        )
        if complete:
            return False
    return True


def _newer_recovery_observation(**overrides):
    item = {
        "lease_epoch": 2,
        "attempt_number": 1,
        "attempt_status": "succeeded",
        "versions": ("page-v2", "typed-v3", "stateful-v4"),
        "status": "succeeded",
        "generic_status": "succeeded",
        "typed_status": "succeeded",
        "stateful_status": "succeeded",
        "validation_status": "succeeded",
        "content_hash": "b" * 64,
        "raw_manifest_key": "raw/fbref/newer.json.zst",
    }
    item.update(overrides)
    return item


@pytest.mark.parametrize(
    ("old_status", "newer", "visible"),
    [
        ("failed", [], True),
        (
            "failed",
            [
                _newer_recovery_observation(
                    versions=("page-v9", "typed-v9", "stateful-v9")
                )
            ],
            True,
        ),
        (
            "failed",
            [_newer_recovery_observation(typed_status="processing")],
            True,
        ),
        (
            "failed",
            [_newer_recovery_observation(attempt_status="claimed")],
            True,
        ),
        (
            "processing",
            [_newer_recovery_observation()],
            True,
        ),
        (
            "failed",
            [
                _newer_recovery_observation(
                    lease_epoch=2, content_hash="b" * 64, status="failed"
                ),
                _newer_recovery_observation(
                    lease_epoch=3, content_hash="a" * 64
                ),
            ],
            False,
        ),
    ],
)
def test_recovery_supersession_behavior_with_faithful_fake(
    old_status, newer, visible
):
    # The final fixture is A -> B -> A. Repeating the old hash does not make
    # chronology ambiguous because the decision uses lease_epoch only.
    assert _faithful_recovery_visibility(
        old_status=old_status,
        newer=newer,
    ) is visible


def _faithful_latest_raw_visibility(*, old_status, newer):
    """The failed-observation rule plus the newest-successful-raw rule."""

    if not _faithful_recovery_visibility(old_status=old_status, newer=newer):
        return False
    for item in newer:
        later = item["lease_epoch"] > 1 or (
            item["lease_epoch"] == 1 and item["attempt_number"] > 1
        )
        committed = (
            item["attempt_status"] == "succeeded"
            and item["raw_manifest_key"]
            and item["content_hash"]
        )
        if later and committed:
            return False
    return True


@pytest.mark.parametrize(
    ("old_status", "newer", "visible"),
    [
        # Without a newer raw the existing rule alone decides.
        ("failed", [], True),
        # A newer committed raw supersedes the old raw however its own
        # observation ended (#1332): failed, pending, or not started yet.
        ("failed", [_newer_recovery_observation(status="failed")], False),
        ("failed", [_newer_recovery_observation(status="processing")], False),
        ("failed", [_newer_recovery_observation(status="skipped")], False),
        # A failed or in-flight later attempt commits no raw: not superseding.
        (
            "failed",
            [_newer_recovery_observation(
                attempt_status="failed",
                raw_manifest_key=None,
                content_hash=None,
            )],
            True,
        ),
        (
            "failed",
            [_newer_recovery_observation(
                attempt_status="claimed",
                raw_manifest_key=None,
                content_hash=None,
            )],
            True,
        ),
        # Equal lease_epoch: the later attempt_number wins.
        (
            "failed",
            [_newer_recovery_observation(lease_epoch=1, attempt_number=2)],
            False,
        ),
        (
            "processing",
            [_newer_recovery_observation(lease_epoch=1, attempt_number=3)],
            False,
        ),
        # A -> B -> A: repeated content hashes never decide recency.
        (
            "failed",
            [
                _newer_recovery_observation(
                    content_hash="c" * 64, status="failed"
                ),
                _newer_recovery_observation(content_hash="a" * 64),
            ],
            False,
        ),
    ],
)
def test_recovery_supersession_with_latest_raw_rule_faithful_fake(
    old_status, newer, visible
):
    assert _faithful_latest_raw_visibility(
        old_status=old_status,
        newer=newer,
    ) is visible


def test_registry_unknown_gender_is_durably_quarantined_then_blocks_caller():
    fetched_at = datetime(2026, 7, 14, tzinfo=timezone.utc)
    persisted = {}

    def handler(sql, params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{
                "successful": True,
                "source": "fbref",
                "fetched_at": fetched_at,
            }], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{"count": 0}], 1
        if "INSERT INTO fbref_control.competition_registry" in sql:
            persisted["competition_id"] = params[1]
            persisted["gender"] = params[4]
            persisted["crawl_state"] = params[7]
            return [], 1
        return [], 0

    store, factory = make_store(handler)

    with pytest.raises(
        StateConflict, match="durably quarantined unknown gender: 99"
    ):
        store.reconcile_competitions(
            str(uuid.uuid4()),
            [competition_entry(99, gender="unknown")],
        )

    assert persisted == {
        "competition_id": "99",
        "gender": "unknown",
        "crawl_state": "quarantined",
    }
    assert factory.connections[0].committed is True
    assert factory.connections[0].rolled_back is False


def test_registry_persists_explicit_skipped_crawl_state_and_audit_metadata():
    fetched_at = datetime(2026, 7, 14, tzinfo=timezone.utc)
    persisted = {}

    def handler(sql, params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{
                "successful": True,
                "source": "fbref",
                "fetched_at": fetched_at,
            }], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{"count": 0}], 1
        if "INSERT INTO fbref_control.competition_registry" in sql:
            persisted["crawl_state"] = params[7]
            persisted["metadata"] = json.loads(params[12])
            return [], 1
        return [], 0

    store, factory = make_store(handler)
    counts = store.reconcile_competitions(
        str(uuid.uuid4()),
        [competition_entry(
            68,
            crawl_state="skipped",
            metadata={
                "current_scope_lifecycle": "discontinued",
                "current_scope_reason": "last_source_season_2009",
            },
        )],
    )

    assert counts["skipped"] == 1
    assert persisted == {
        "crawl_state": "skipped",
        "metadata": {
            "current_scope_lifecycle": "discontinued",
            "current_scope_reason": "last_source_season_2009",
        },
    }
    assert factory.connections[0].committed is True


def test_registry_shrink_over_ten_percent_rolls_back_without_override():
    fetched_at = datetime(2026, 7, 14, tzinfo=timezone.utc)

    def handler(sql, _params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{
                "successful": True,
                "source": "fbref",
                "fetched_at": fetched_at,
            }], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{"count": 100}], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    with pytest.raises(StateConflict, match="100 -> 89"):
        store.reconcile_competitions(
            str(uuid.uuid4()),
            [competition_entry(index) for index in range(89)],
        )

    assert factory.connections[0].rolled_back is True
    statements = [sql for sql, _ in factory.connections[0].fake_cursor.executions]
    assert not any("UPDATE fbref_control.competition_registry" in sql for sql in statements)


def test_registry_shrink_override_is_durable_and_not_rewritten():
    fetched_at = datetime(2026, 7, 14, tzinfo=timezone.utc)
    captured = {}

    def handler(sql, params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{
                "successful": True,
                "source": "fbref",
                "fetched_at": fetched_at,
            }], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{"count": 1}], 1
        if "registry_reconciliation_override" in sql:
            captured["sql"] = sql
            captured["params"] = params
            return [], 1
        return [], 0

    snapshot_id = str(uuid.uuid4())
    store, factory = make_store(handler)
    counts = store.reconcile_competitions(
        snapshot_id,
        [],
        shrink_override_reason="source announced league retirement",
    )

    assert counts["snapshot_shrink_overridden"] == 1
    assert captured["params"] == (
        snapshot_id,
        "source announced league retirement",
    )
    assert "ON CONFLICT (snapshot_id, override_type) DO NOTHING" in captured["sql"]
    assert factory.connections[0].committed is True


def test_competition_disappearance_debounces_two_accepted_snapshots():
    fetched_at = datetime(2026, 7, 14, tzinfo=timezone.utc)
    registry = {
        "consecutive_misses": 0,
        "lifecycle_state": "present",
        "present": True,
    }
    missing_sql = []

    def handler(sql, _params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{
                "successful": True,
                "source": "fbref",
                "fetched_at": fetched_at,
            }], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{
                "count": int(registry["lifecycle_state"] != "disappeared")
            }], 1
        if "registry_reconciliation_override" in sql:
            return [], 1
        if "SET consecutive_misses = consecutive_misses + 1" in sql:
            missing_sql.append(sql)
            registry["consecutive_misses"] += 1
            if registry["consecutive_misses"] >= 2:
                registry.update(
                    lifecycle_state="disappeared",
                    present=False,
                )
            else:
                registry.update(
                    lifecycle_state="missing_once",
                    present=True,
                )
            return [], 1
        if "ELSE 'queued'" in sql:
            eligible = (
                registry["lifecycle_state"] in {"present", "missing_once"}
                and registry["present"]
            )
            return [], int(eligible)
        if "SET state = CASE" in sql:
            eligible = (
                registry["lifecycle_state"] in {"present", "missing_once"}
                and registry["present"]
            )
            return [], int(not eligible)
        return [], 0

    store, _ = make_store(handler)
    first = store.reconcile_competitions(
        str(uuid.uuid4()),
        [],
        shrink_override_reason="accepted empty source snapshot 1",
    )
    assert registry == {
        "consecutive_misses": 1,
        "lifecycle_state": "missing_once",
        "present": True,
    }
    assert first["frontier_scope_closed"] == 0

    second = store.reconcile_competitions(
        str(uuid.uuid4()),
        [],
        shrink_override_reason="accepted empty source snapshot 2",
    )
    assert registry == {
        "consecutive_misses": 2,
        "lifecycle_state": "disappeared",
        "present": False,
    }
    assert second["frontier_scope_closed"] == 1
    assert all(
        "present = consecutive_misses + 1 < 2" in sql
        for sql in missing_sql
    )


def _new_reconcile_scope_database():
    database = sqlite3.connect(":memory:")
    database.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    database.create_function("clock_timestamp", 0, lambda: "2026-10-29 12:00:00")
    database.execute(
        "CREATE TABLE fbref_control.competition_registry (source TEXT, "
        "competition_id TEXT, gender TEXT, crawl_state TEXT, lifecycle_state TEXT, "
        "present INTEGER, metadata TEXT)"
    )
    database.execute(
        "CREATE TABLE fbref_control.page_frontier (target_id TEXT, source TEXT, "
        "source_ids TEXT, refresh_policy TEXT, state TEXT, next_fetch_at TEXT, "
        "retry_after TEXT, last_error_class TEXT, last_error_message TEXT, "
        "last_content_hash TEXT, last_fetched_at TEXT, last_http_status INTEGER, "
        "updated_at TEXT)"
    )
    database.execute(
        "CREATE TABLE fbref_control.incomplete_match_refetch (target_id TEXT, "
        "attempts INTEGER, logical_refresh_id TEXT, window_started_at TEXT, "
        "exhausted_at TEXT)"
    )
    return database


def _reconcile_scope_on_sqlite(
    registry_rows, frontier_rows, *, database=None, refetch_rows=()
):
    """Run the production reconcile frontier UPDATEs on SQLite JSON/UPDATE FROM."""
    owns_database = database is None
    if owns_database:
        database = _new_reconcile_scope_database()
    for row in registry_rows:
        database.execute(
            "INSERT INTO fbref_control.competition_registry VALUES (?,?,?,?,?,?,?)",
            ("fbref", row["competition_id"], row.get("gender", "male"),
             row["crawl_state"], row.get("lifecycle_state", "present"),
             int(row.get("present", True)), json.dumps(row.get("metadata", {}))),
        )
    for row in frontier_rows:
        database.execute(
            "INSERT INTO fbref_control.page_frontier (target_id, source, source_ids, "
            "refresh_policy, state, next_fetch_at, retry_after, last_error_class, "
            "last_content_hash, last_fetched_at, last_http_status, last_error_message, "
            "updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (row["target_id"], "fbref",
             json.dumps({"competition_id": row["competition_id"]}),
             row["refresh_policy"], row["state"], row.get("next_fetch_at"),
             row.get("retry_after"), row.get("last_error_class"),
             row.get("last_content_hash"), row.get("last_fetched_at"),
             row.get("last_http_status", 200), row.get("last_error_message"),
             row.get("updated_at")),
        )
    for row in refetch_rows:
        database.execute(
            "INSERT INTO fbref_control.incomplete_match_refetch VALUES (?,?,?,?,?)",
            (row["target_id"], row.get("attempts", 1),
             row.get("logical_refresh_id", str(uuid.uuid4())),
             row.get("window_started_at", "2026-10-20"), row.get("exhausted_at")),
        )

    def handler(sql, _params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{"successful": True, "source": "fbref",
                     "fetched_at": datetime(2026, 10, 29, tzinfo=timezone.utc)}], 1
        if "SELECT max(last_seen_at) AS latest" in sql:
            return [{"latest": None}], 1
        if "SELECT count(*) AS count" in sql:
            return [{"count": 0}], 1
        if sql.startswith("UPDATE fbref_control.page_frontier AS frontier"):
            return [], database.execute(sql).rowcount
        return [], 0

    store, _ = make_store(handler)
    try:
        counts = store.reconcile_competitions(str(uuid.uuid4()), [])
        states = {
            row[0]: row[1:] for row in database.execute(
                "SELECT target_id, state, next_fetch_at, last_error_class "
                "FROM fbref_control.page_frontier"
            )
        }
        messages = {
            row[0]: row[1] for row in database.execute(
                "SELECT target_id, last_error_message FROM fbref_control.page_frontier"
            )
        }
    finally:
        if owns_database:
            database.close()
    return counts, states, messages


def _reconcile_refetch_snapshot(database):
    return {
        "frontier": database.execute(
            "SELECT target_id, source, source_ids, refresh_policy, state, "
            "next_fetch_at, retry_after, last_error_class, last_error_message, "
            "last_content_hash, last_fetched_at, last_http_status, updated_at "
            "FROM fbref_control.page_frontier ORDER BY target_id"
        ).fetchall(),
        "refetch": database.execute(
            "SELECT target_id, attempts, logical_refresh_id, window_started_at, "
            "exhausted_at FROM fbref_control.incomplete_match_refetch "
            "ORDER BY target_id"
        ).fetchall(),
    }


def test_reconcile_restores_assigned_incomplete_refetch_after_skip():
    database = _new_reconcile_scope_database()
    scheduled_at = "2026-10-30 01:02:03"
    retry_after = "2026-10-30 04:05:06"
    discontinued = {
        "current_scope_lifecycle": "discontinued",
        "current_scope_reason": "last_source_season_2010",
    }
    target = {
        "target_id": "match", "competition_id": "68",
        "refresh_policy": "historical_once", "state": "retry",
        "next_fetch_at": scheduled_at, "retry_after": retry_after,
        "last_error_class": "IncompleteMatchPageError",
        "last_error_message": "scored_match_incomplete",
        "last_content_hash": "incomplete-hash", "last_fetched_at": "2026-10-01",
        "updated_at": "2026-10-28 01:02:03",
    }
    try:
        first, _, _ = _reconcile_scope_on_sqlite(
            [{"competition_id": "68", "crawl_state": "skipped"}],
            [target],
            database=database,
            refetch_rows=[{"target_id": "match", "logical_refresh_id": "refresh-1"}],
        )
        assert first["frontier_scope_reopened"] == 0
        assert first["frontier_scope_closed"] == 1
        assert database.execute(
            "SELECT state FROM fbref_control.page_frontier WHERE target_id = 'match'"
        ).fetchone() == ("skipped",)
        assert database.execute(
            "SELECT attempts, exhausted_at FROM fbref_control.incomplete_match_refetch "
            "WHERE target_id = 'match'"
        ).fetchone() == (1, None)

        database.execute(
            "UPDATE fbref_control.competition_registry SET metadata = ? "
            "WHERE competition_id = '68'",
            (json.dumps(discontinued),),
        )
        repaired, states, _ = _reconcile_scope_on_sqlite([], [], database=database)
        assert repaired["frontier_scope_reopened"] == 1
        assert repaired["frontier_scope_closed"] == 0
        assert states["match"] == (
            "retry", scheduled_at, "IncompleteMatchPageError",
        )
        assert database.execute(
            "SELECT retry_after, last_error_message, last_content_hash, last_fetched_at "
            "FROM fbref_control.page_frontier WHERE target_id = 'match'"
        ).fetchone() == (
            retry_after, "scored_match_incomplete", "incomplete-hash", "2026-10-01",
        )
        before = _reconcile_refetch_snapshot(database)

        again, _, _ = _reconcile_scope_on_sqlite([], [], database=database)
        assert again["frontier_scope_reopened"] == 0
        assert again["frontier_scope_closed"] == 0
        assert _reconcile_refetch_snapshot(database) == before
    finally:
        database.close()


def test_reconcile_refetch_reopen_preserves_priority_and_requires_pending_row():
    database = _new_reconcile_scope_database()
    discontinued = {
        "current_scope_lifecycle": "discontinued",
        "current_scope_reason": "last_source_season_2010",
    }
    scheduled = {
        "next_fetch_at": "2026-10-30 01:02:03",
        "retry_after": "2026-10-30 04:05:06",
        "updated_at": "2026-10-28 01:02:03",
    }
    processed = {"last_content_hash": "h", "last_fetched_at": "2026-10-01"}

    def target(name, error="IncompleteMatchPageError", **changes):
        return {
            "target_id": name, "competition_id": "68",
            "refresh_policy": "historical_once", "state": "retry",
            "last_error_class": error, **processed, **scheduled, **changes,
        }

    rows = [
        target("moved_301", last_http_status=301),
        target("moved_308", last_http_status=308),
        target("contract", error="ParseContractQuarantined",
               last_error_message="unusable table shape"),
        target("without_refetch"),
        target("without_refetch_or_raw", last_content_hash=None, last_fetched_at=None),
        target("exhausted"),
    ]
    refetch_rows = [
        {"target_id": name, "logical_refresh_id": f"refresh-{name}"}
        for name in ("moved_301", "moved_308", "contract")
    ] + [{
        "target_id": "exhausted", "logical_refresh_id": "refresh-exhausted",
        "exhausted_at": "2026-10-28 05:00:00",
    }]
    try:
        _reconcile_scope_on_sqlite(
            [{"competition_id": "68", "crawl_state": "skipped"}], rows,
            database=database, refetch_rows=refetch_rows,
        )
        database.execute(
            "UPDATE fbref_control.competition_registry SET metadata = ? "
            "WHERE competition_id = '68'",
            (json.dumps(discontinued),),
        )
        repaired, states, messages = _reconcile_scope_on_sqlite([], [], database=database)
        assert repaired["frontier_scope_reopened"] == len(rows)
        assert states == {
            "moved_301": ("quarantined", None, "RedirectUnresolved"),
            "moved_308": ("quarantined", None, "RedirectUnresolved"),
            "contract": ("quarantined", None, "ParseContractQuarantined"),
            "without_refetch": ("fetched", None, "IncompleteMatchPageError"),
            "without_refetch_or_raw": (
                "queued", "2026-10-29 12:00:00", "IncompleteMatchPageError",
            ),
            "exhausted": ("fetched", None, "IncompleteMatchPageError"),
        }
        assert messages["moved_301"] == "HTTP 301; awaiting #1933"
        assert messages["moved_308"] == "HTTP 308; awaiting #1933"
        assert messages["contract"] == "unusable table shape"
        assert database.execute(
            "SELECT count(*) FROM fbref_control.page_frontier "
            "WHERE retry_after IS NOT NULL"
        ).fetchone() == (0,)
        before = _reconcile_refetch_snapshot(database)

        again, _, _ = _reconcile_scope_on_sqlite([], [], database=database)
        assert again["frontier_scope_reopened"] == 0
        assert again["frontier_scope_closed"] == 0
        assert _reconcile_refetch_snapshot(database) == before
    finally:
        database.close()


def test_reconcile_keeps_and_restores_history_of_discontinued_competitions():
    discontinued = {
        "competition_id": "68", "crawl_state": "skipped",
        "metadata": {"current_scope_lifecycle": "discontinued",
                     "current_scope_reason": "last_source_season_2010"},
    }
    processed = {"last_content_hash": "h", "last_fetched_at": "2026-10-01"}
    counts, states, _ = _reconcile_scope_on_sqlite(
        [
            discontinued,
            # Same lifecycle evidence cannot rescue other closures.
            dict(discontinued, competition_id="70", gender="female"),
            dict(discontinued, competition_id="71", lifecycle_state="disappeared",
                 present=False),
            {"competition_id": "72", "crawl_state": "skipped"},
        ],
        [
            # Skipped by an earlier reconcile: processed root returns as done,
            # an unfetched one is queued.
            {"target_id": "root", "competition_id": "68", "refresh_policy": "historical_once",
             "state": "skipped", **processed},
            {"target_id": "schedule", "competition_id": "68",
             "refresh_policy": "historical_once", "state": "skipped"},
            {"target_id": "done", "competition_id": "68", "refresh_policy": "historical_once",
             "state": "fetched", **processed},
            {"target_id": "leased", "competition_id": "68",
             "refresh_policy": "historical_once", "state": "leased"},
            {"target_id": "daily", "competition_id": "68",
             "refresh_policy": "current_season_daily", "state": "queued",
             "next_fetch_at": "2026-10-29"},
            {"target_id": "female", "competition_id": "70",
             "refresh_policy": "historical_once", "state": "fetched", **processed},
            {"target_id": "gone", "competition_id": "71",
             "refresh_policy": "historical_once", "state": "fetched", **processed},
            {"target_id": "plain_skip", "competition_id": "72",
             "refresh_policy": "historical_once", "state": "fetched", **processed},
        ],
    )
    assert states == {
        "root": ("fetched", None, None),
        "schedule": ("queued", "2026-10-29 12:00:00", None),
        "done": ("fetched", None, None),
        "leased": ("leased", None, None),
        "daily": ("skipped", None, None),
        "female": ("quarantined", None, "ScopeQuarantined"),
        "gone": ("skipped", None, None),
        "plain_skip": ("skipped", None, None),
    }
    assert counts["frontier_scope_reopened"] == 2
    assert counts["frontier_scope_closed"] == 4

    # Idempotent: a second accepted snapshot changes nothing for history.
    _, again, _ = _reconcile_scope_on_sqlite(
        [discontinued],
        [{"target_id": "root", "competition_id": "68", "refresh_policy": "historical_once",
          "state": "fetched", **processed}],
    )
    assert again == {"root": ("fetched", None, None)}


def test_reconcile_keeps_active_competition_reopen_queued():
    _, states, _ = _reconcile_scope_on_sqlite(
        [{"competition_id": "9", "crawl_state": "active"}],
        [{"target_id": "root", "competition_id": "9", "refresh_policy": "historical_once",
          "state": "skipped", "last_content_hash": "h", "last_fetched_at": "2026-10-01"},
         {"target_id": "parked", "competition_id": "9",
          "refresh_policy": "current_season_daily", "state": "quarantined",
          "last_error_class": "ScopeQuarantined"}],
    )
    assert states == {
        "root": ("queued", "2026-10-29 12:00:00", None),
        "parked": ("queued", "2026-10-29 12:00:00", None),
    }


def test_reconcile_parks_redirected_history_instead_of_restoring_it():
    # Processed schedule answered 301, an older reconcile skipped the retry:
    # the reopen must park it, not restore fetched over the redirect (#1949).
    discontinued = {
        "competition_id": "68", "crawl_state": "skipped",
        "metadata": {"current_scope_lifecycle": "discontinued",
                     "current_scope_reason": "last_source_season_2010"},
    }
    processed = {"last_content_hash": "h", "last_fetched_at": "2026-10-01",
                 "last_error_class": "http_status"}
    counts, states, messages = _reconcile_scope_on_sqlite(
        [discontinued, {"competition_id": "9", "crawl_state": "active"}],
        [{"target_id": "moved", "competition_id": "68", "refresh_policy": "historical_once",
          "state": "skipped", "last_http_status": 301, **processed},
         {"target_id": "moved_new", "competition_id": "68",
          "refresh_policy": "historical_once", "state": "skipped", "last_http_status": 308},
         # Active scope keeps requeueing a 301 as the daily pipeline does.
         {"target_id": "active", "competition_id": "9", "refresh_policy": "historical_once",
          "state": "skipped", "last_http_status": 301, **processed}],
    )
    assert states == {
        "moved": ("quarantined", None, "RedirectUnresolved"),
        "moved_new": ("quarantined", None, "RedirectUnresolved"),
        "active": ("queued", "2026-10-29 12:00:00", "http_status"),
    }
    assert messages["moved"] == "HTTP 301; awaiting #1933"
    assert messages["moved_new"] == "HTTP 308; awaiting #1933"
    assert counts["frontier_scope_reopened"] == 3


def test_reconcile_restores_terminal_quarantine_instead_of_fetched():
    # ParseContractQuarantined -> an older reconcile skipped it (class kept)
    # -> repair: the verdict comes back, not a fetched state (#1949).
    discontinued = {
        "competition_id": "68", "crawl_state": "skipped",
        "metadata": {"current_scope_lifecycle": "discontinued",
                     "current_scope_reason": "last_source_season_2010"},
    }
    processed = {"last_content_hash": "h", "last_fetched_at": "2026-10-01"}
    rows = [
        {"target_id": "contract", "competition_id": "68", "refresh_policy": "historical_once",
         "state": "skipped", "last_error_class": "ParseContractQuarantined",
         "last_error_message": "unusable table shape", **processed},
        {"target_id": "still_parked", "competition_id": "68",
         "refresh_policy": "historical_once", "state": "quarantined",
         "last_error_class": "ParseContractQuarantined", **processed},
        # A transient fetch failure is not a verdict: the processed raw stands.
        {"target_id": "transient", "competition_id": "68", "refresh_policy": "historical_once",
         "state": "skipped", "last_error_class": "timeout", **processed},
    ]
    counts, states, messages = _reconcile_scope_on_sqlite([discontinued], rows)
    assert messages["contract"] == "unusable table shape"
    assert states == {
        "contract": ("quarantined", None, "ParseContractQuarantined"),
        "still_parked": ("quarantined", None, "ParseContractQuarantined"),
        "transient": ("fetched", None, "timeout"),
    }
    assert counts["frontier_scope_reopened"] == 2
    assert counts["frontier_scope_closed"] == 0
    # A second pass leaves the restored verdict alone.
    rows[0]["state"] = "quarantined"
    rows[2]["state"] = "fetched"
    again = _reconcile_scope_on_sqlite([discontinued], rows)
    assert again[1] == states
    assert again[0]["frontier_scope_reopened"] == again[0]["frontier_scope_closed"] == 0


def test_redirect_parking_text_has_one_definition():
    reopen = inspect.getsource(ControlStore.reconcile_competitions)
    park = inspect.getsource(ControlStore.park_redirected_targets)
    for source in (reopen, park):
        assert "{_REDIRECT_PARK_MESSAGE_SQL}" in source
        assert "{_REDIRECT_HTTP_STATUS_SQL}" in source
        assert "awaiting #1933" not in source


_E2E_SCHEMA = (
    "CREATE TABLE fbref_control.competition_registry (source TEXT, competition_id TEXT, "
    "canonical_url TEXT, name TEXT, gender TEXT, classification TEXT, calendar_type TEXT, "
    "lifecycle_state TEXT, crawl_state TEXT, present INTEGER, consecutive_misses INTEGER, "
    "first_seen_at TEXT, last_seen_at TEXT, first_snapshot_id TEXT, last_snapshot_id TEXT, "
    "metadata TEXT, PRIMARY KEY (source, competition_id))",
    "CREATE TABLE fbref_control.snapshot_competition (snapshot_id TEXT, source TEXT, "
    "competition_id TEXT, PRIMARY KEY (snapshot_id, source, competition_id))",
    "CREATE TABLE fbref_control.season_registry (source TEXT, competition_id TEXT, "
    "season_id TEXT, lifecycle_state TEXT, present INTEGER, is_current INTEGER)",
    "CREATE TABLE fbref_control.season_alias (source TEXT, competition_id TEXT, "
    "alias TEXT, season_id TEXT)",
    "CREATE TABLE fbref_control.frontier_provenance (child_target_id TEXT, "
    "carried_competition_id TEXT, carried_season_id TEXT)",
    "CREATE TABLE fbref_control.page_frontier (target_id TEXT PRIMARY KEY, source TEXT, "
    "page_kind TEXT, canonical_url TEXT, source_ids TEXT, refresh_policy TEXT, state TEXT, "
    "next_fetch_at TEXT, retry_after TEXT, last_error_class TEXT, last_error_message TEXT, "
    "last_content_hash TEXT, last_fetched_at TEXT, last_http_status INTEGER, updated_at TEXT)",
    "CREATE TABLE fbref_control.incomplete_match_refetch (target_id TEXT, "
    "attempts INTEGER, logical_refresh_id TEXT, window_started_at TEXT, exhausted_at TEXT)",
    "CREATE TABLE fbref_control.fetch_attempt (target_id TEXT, content_hash TEXT, "
    "status TEXT, logical_refresh_id TEXT)",
    "CREATE TABLE fbref_control.observation_processing (logical_refresh_id TEXT, "
    "parser_version TEXT, typed_parser_version TEXT, stateful_parser_version TEXT, "
    "status TEXT, generic_status TEXT, typed_status TEXT, stateful_status TEXT, "
    "validation_status TEXT, updated_at TEXT)",
    "CREATE TABLE fbref_control.history_campaign_season (campaign_id TEXT, "
    "competition_id TEXT, season_id TEXT, year INTEGER, canonical_url TEXT, state TEXT, "
    "catalog_snapshot_id TEXT, direct_match_only INTEGER, discovered INTEGER, "
    "remaining INTEGER, updated_at TEXT)",
)
# PostgreSQL-only spellings in the production statements, and their SQLite twins.
_E2E_DIALECT = (
    ("%s::jsonb", "%s"),
    ("= ANY(%s::text[])", "IN (SELECT value FROM json_each(%s))"),
    ("=ANY(%s)", " IN (SELECT value FROM json_each(%s))"),
    ("frontier.source_ids ? 'competition_id'",
     "json_extract(frontier.source_ids, '$.competition_id') IS NOT NULL"),
    ("count(DISTINCT ( scoped.competition_id, scoped.season_id ))",
     "count(DISTINCT scoped.competition_id || '/' || coalesce(scoped.season_id, ''))"),
    ("bool_or(", "max("),
    ("strpos(", "instr("),
    ("history_campaign_season campaign SET", "history_campaign_season AS campaign SET"),
    ("%s", "?"),
)


def _e2e_execute(database, sql, params):
    for postgres, sqlite in _E2E_DIALECT:
        sql = sql.replace(postgres, sqlite)
    values = tuple(
        json.dumps(value) if isinstance(value, (list, tuple))
        else value.isoformat() if isinstance(value, datetime)
        else value
        for value in params or ()
    )
    cursor = database.execute(sql, values)
    return [dict(row) for row in cursor.fetchall()], cursor.rowcount


def test_repair_twice_keeps_discontinued_history_closed_without_campaign_debt():
    """Index reconcile (with qualifiers) + campaign health on one SQLite state (#1949)."""
    from scrapers.fbref.discovery import DISCOVERY_PARSER_VERSION
    from scrapers.fbref.history import CAMPAIGN_ID, HistoryCampaign
    from scrapers.fbref.page_document import PAGE_DOCUMENT_VERSION
    from scrapers.fbref.typed_bronze import TYPED_BRONZE_PARSER_VERSION

    database = sqlite3.connect(":memory:")
    database.row_factory = sqlite3.Row
    database.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    database.create_function("clock_timestamp", 0, lambda: "2026-10-29 12:00:00")
    for statement in _E2E_SCHEMA:
        database.execute(statement)
    discontinued = {"current_scope_lifecycle": "discontinued",
                    "current_scope_reason": "last_source_season_2010"}
    database.executemany(
        "INSERT INTO fbref_control.competition_registry (source, competition_id, gender, "
        "lifecycle_state, crawl_state, present, consecutive_misses, last_snapshot_id, "
        "metadata) VALUES ('fbref', ?, 'male', 'present', ?, 1, 0, 'old', ?)",
        [("68", "skipped", json.dumps(discontinued)), ("9", "active", "{}")],
    )
    targets = []
    for season, schedule_status in (("2009", 200), ("2010", 301)):
        database.execute(
            "INSERT INTO fbref_control.season_registry VALUES "
            "('fbref', '68', ?, 'present', 1, 0)", (season,))
        database.execute(
            "INSERT INTO fbref_control.history_campaign_season VALUES "
            "(?, '68', ?, ?, ?, 'pending', NULL, 0, 0, 0, NULL)",
            (CAMPAIGN_ID, season, int(season), f"https://fbref.com/en/comps/68/{season}"))
        for kind, status in (("season", 200), ("schedule", schedule_status)):
            targets.append((
                f"fbref:{kind}:68:{season}", kind,
                json.dumps({"competition_id": "68", "season_id": season}),
                "historical_once", "skipped",
                "http_status" if status != 200 else None, status,
            ))
    targets += [
        ("fbref:competition:68", "competition", json.dumps({"competition_id": "68"}),
         "current_weekly", "queued", None, 200),
        ("fbref:competition:80", "competition", json.dumps({"competition_id": "80"}),
         "current_weekly", "queued", None, 200),
    ]
    for target_id, kind, source_ids, policy, state, error_class, status in targets:
        database.execute(
            "INSERT INTO fbref_control.page_frontier (target_id, source, page_kind, "
            "canonical_url, source_ids, refresh_policy, state, last_error_class, "
            "last_content_hash, last_fetched_at, last_http_status) "
            "VALUES (?, 'fbref', ?, ?, ?, ?, ?, ?, ?, '2026-10-01', ?)",
            (target_id, kind, "https://fbref.com/" + target_id, source_ids, policy,
             state, error_class, "hash:" + target_id, status))
        database.execute(
            "INSERT INTO fbref_control.fetch_attempt VALUES (?, ?, 'succeeded', ?)",
            (target_id, "hash:" + target_id, "refresh:" + target_id))
        database.execute(
            "INSERT INTO fbref_control.observation_processing VALUES "
            "(?, ?, ?, ?, 'succeeded', 'succeeded', 'succeeded', 'succeeded', 'succeeded', '2026-10-01')",
            ("refresh:" + target_id, PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION,
             DISCOVERY_PARSER_VERSION))

    on_sqlite = (
        "INSERT INTO fbref_control.competition_registry",
        "INSERT INTO fbref_control.snapshot_competition",
        "UPDATE fbref_control.competition_registry",
        "UPDATE fbref_control.page_frontier AS frontier",
        "SELECT count(*) AS count FROM fbref_control.competition_registry",
        "SELECT year,state,count(*) AS count FROM fbref_control.history_campaign_season",
    )

    def handler(sql, params):
        if "SELECT * FROM fbref_control.registry_snapshot" in sql:
            return [{"successful": True, "source": "fbref",
                     "fetched_at": datetime(2026, 10, 29, tzinfo=timezone.utc)}], 1
        if sql.startswith(on_sqlite) or ", health AS (" in sql:
            return _e2e_execute(database, sql, params)
        # Locks, catalog reads (no new campaign rows) and the latest-seen guard.
        return [], 0

    index = [
        competition_entry(9),
        competition_entry(68, crawl_state="skipped", metadata=discontinued),
        CompetitionRegistryEntry(
            competition_id="80",
            canonical_url="https://fbref.com/en/comps/80/history/Seasons",
            name="Champions League Qualifying", gender="male",
            classification="international_cup",
        ),
    ]

    def frontier():
        return {row["target_id"]: (row["state"], row["last_error_class"]) for row in
                database.execute("SELECT * FROM fbref_control.page_frontier")}

    def campaign():
        return {row["season_id"]: (row["state"], row["discovered"], row["remaining"])
                for row in database.execute(
                    "SELECT * FROM fbref_control.history_campaign_season")}

    class LineCommentFreeCursor(FakeCursor):
        # FakeCursor joins lines; drop SQL line comments before they swallow the rest.
        def execute(self, sql, params=None):
            super().execute(re.sub(r"--[^\n]*", "", sql), params)

    def factory(_dsn):
        connection = FakeConnection(handler)
        connection.fake_cursor = LineCommentFreeCursor(handler)
        return connection

    store = ControlStore("postgresql://test/db", connection_factory=factory)
    try:
        passes = []
        for _ in range(2):
            counts = store.reconcile_competitions(str(uuid.uuid4()), index)
            summary = HistoryCampaign(store).reconcile()
            passes.append((counts, frontier(), campaign(), summary))
    finally:
        database.close()

    (first, after_first, campaign_first, summary), (second, after_second, campaign_second, _) = passes
    expected = {
        "fbref:season:68:2009": ("fetched", None),
        "fbref:schedule:68:2009": ("fetched", None),
        "fbref:season:68:2010": ("fetched", None),
        "fbref:schedule:68:2010": ("quarantined", "RedirectUnresolved"),
        "fbref:competition:68": ("skipped", None),
        "fbref:competition:80": ("queued", None),
    }
    assert after_first == expected
    assert after_second == expected
    assert campaign_first == campaign_second == {
        "2009": ("closed", 2, 0), "2010": ("closed", 2, 0),
    }
    assert summary["years"] == {"2010": {"closed": 1}, "2009": {"closed": 1}}
    assert first["frontier_scope_reopened"] == 4
    assert second["frontier_scope_reopened"] == 0
    # The second pass re-touches only the already-closed weekly target.
    assert first["frontier_scope_closed"] == second["frontier_scope_closed"] == 1


def test_historical_competition_predicate_has_one_definition():
    from scrapers.fbref.control import store as store_module

    users = [
        ControlStore.reconcile_competitions,
        ControlStore.eligible_historical_competitions,
        ControlStore.list_schedule_recovery_quarantine,
        ControlStore.list_schedule_recovery_seasons,
    ]
    for method in users:
        source = inspect.getsource(method)
        assert "{_HISTORICAL_COMPETITION_SQL}" in source, method.__name__
        assert "current_scope_lifecycle" not in source, method.__name__
    assert inspect.getsource(ControlStore.reconcile_competitions).count(
        "{_HISTORICAL_COMPETITION_SQL}") == 2
    assert inspect.getsource(store_module).count("'current_scope_lifecycle'") == 1


def test_history_campaign_reconcile_ignores_nonhistorical_subpages_terminal_and_version_lag():
    """Serie A 2025-2026 deadlock regression: close only truly finished seasons."""
    from scrapers.fbref.discovery import DISCOVERY_PARSER_VERSION
    from scrapers.fbref.history import CAMPAIGN_ID, HistoryCampaign
    from scrapers.fbref.page_document import PAGE_DOCUMENT_VERSION
    from scrapers.fbref.typed_bronze import TYPED_BRONZE_PARSER_VERSION

    database = sqlite3.connect(":memory:")
    database.row_factory = sqlite3.Row
    database.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    database.create_function("clock_timestamp", 0, lambda: "2026-12-31 15:00:00")
    for statement in _E2E_SCHEMA:
        database.execute(statement)

    for cid in ("11", "12", "13"):
        database.execute(
            "INSERT INTO fbref_control.competition_registry (source, competition_id, gender, "
            "lifecycle_state, crawl_state, present, consecutive_misses, last_snapshot_id, metadata) "
            "VALUES ('fbref', ?, 'male', 'present', 'active', 1, 0, 'snap', '{}')",
            (cid,),
        )
        database.execute(
            "INSERT INTO fbref_control.season_registry VALUES "
            "('fbref', ?, '2025-2026', 'present', 1, 0)",
            (cid,),
        )
        database.execute(
            "INSERT INTO fbref_control.history_campaign_season VALUES "
            "(?, ?, '2025-2026', 2025, ?, 'in_progress', NULL, 0, 0, 0, NULL)",
            (CAMPAIGN_ID, cid, f"https://fbref.com/en/comps/{cid}/2025-2026"),
        )

    rows = [
        # 11 / 2025-2026: Serie A finished all real historical_once pages
        ("fbref:season:11:2025-2026", "season", "https://fbref.com/en/comps/11/2025-2026", "11", "historical_once", "fetched", None, "h1", (PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION)),
        ("fbref:schedule:11:2025-2026", "schedule", "https://fbref.com/en/comps/11/2025-2026/schedule", "11", "historical_once", "fetched", None, "h2", (PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION)),
        ("fbref:squad:11:roster-v6", "squad", "https://fbref.com/en/squads/abc/2025-2026/Team-Stats", "11", "historical_once", "fetched", None, "h3", (PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION)),
        ("fbref:squad:11:roster-v4", "squad", "https://fbref.com/en/squads/abd/2025-2026/Team-Stats", "11", "historical_once", "fetched", None, "h4", ("fbref-page-document-v4", "fbref-typed-bronze-v5", DISCOVERY_PARSER_VERSION)),
        ("fbref:squad:11:sub-matchlogs", "squad", "https://fbref.com/en/squads/abc/2025-2026/matchlogs/all_comps/schedule/Team", "11", "historical_once", "queued", None, None, None),
        ("fbref:squad:11:sub-wages", "squad", "https://fbref.com/en/squads/abc/wages", "11", "historical_once", "queued", None, None, None),
        ("fbref:squad:11:monthly", "squad", "https://fbref.com/en/squads/def/2021-2022/Team-Stats", "11", "monthly", "queued", None, None, None),
        ("fbref:match:11:rolled-over", "match", "https://fbref.com/en/matches/11111111/Match", "11", "current_completed_once", "quarantined", "ScopeQuarantined", "h5", (PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION)),
        ("fbref:squad:11:contract-q", "squad", "https://fbref.com/en/squads/ghi/2025-2026/Team-Stats", "11", "historical_once", "quarantined", "ParseContractQuarantined", "h6", None),
        ("fbref:squad:11:dead-oversize", "squad", "https://fbref.com/en/squads/jkl/2025-2026/Team-Stats", "11", "historical_once", "dead", "response_too_large", None, None),
        # 12 / 2025-2026: one real queued roster squad + one prior-succeeded/later-failed squad remain
        ("fbref:season:12:2025-2026", "season", "https://fbref.com/en/comps/12/2025-2026", "12", "historical_once", "fetched", None, "h7", (PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION)),
        ("fbref:squad:12:queued-roster", "squad", "https://fbref.com/en/squads/999/2025-2026/Real-Team-Stats", "12", "historical_once", "queued", None, None, None),
        ("fbref:squad:12:later-failed", "squad", "https://fbref.com/en/squads/998/2025-2026/Broken-Team-Stats", "12", "historical_once", "fetched", None, "h8", ("fbref-page-document-v4", "fbref-typed-bronze-v5", DISCOVERY_PARSER_VERSION)),
        # 13 / 2025-2026: rolled-over daily root not yet seeded as historical_once
        ("fbref:season:13:2025-2026", "season", "https://fbref.com/en/comps/13/2025-2026", "13", "daily", "quarantined", "ScopeQuarantined", None, None),
    ]
    for tid, kind, url, cid, policy, state, error_class, content_hash, obs in rows:
        database.execute(
            "INSERT INTO fbref_control.page_frontier (target_id, source, page_kind, "
            "canonical_url, source_ids, refresh_policy, state, last_error_class, "
            "last_content_hash, last_fetched_at, last_http_status) "
            "VALUES (?, 'fbref', ?, ?, ?, ?, ?, ?, ?, '2026-12-30', 200)",
            (tid, kind, url, json.dumps({"competition_id": cid, "season_id": "2025-2026"}),
             policy, state, error_class, content_hash),
        )
        if obs is not None:
            refresh_id = f"refresh:{tid}"
            database.execute(
                "INSERT INTO fbref_control.fetch_attempt VALUES (?, ?, 'succeeded', ?)",
                (tid, content_hash, refresh_id),
            )
            database.execute(
                "INSERT INTO fbref_control.observation_processing VALUES "
                "(?, ?, ?, ?, 'succeeded', 'succeeded', 'succeeded', 'succeeded', 'succeeded', '2026-12-30 10:00:00')",
                (refresh_id, obs[0], obs[1], obs[2]),
            )
            if tid == "fbref:squad:12:later-failed":
                database.execute(
                    "INSERT INTO fbref_control.observation_processing VALUES "
                    "(?, ?, ?, ?, 'failed', 'succeeded', 'failed', 'succeeded', 'failed', '2026-12-30 12:00:00')",
                    (refresh_id, PAGE_DOCUMENT_VERSION, TYPED_BRONZE_PARSER_VERSION, DISCOVERY_PARSER_VERSION),
                )

    def handler(sql, params):
        if sql.startswith(
            "SELECT year,state,count(*) AS count FROM fbref_control.history_campaign_season"
        ) or ", health AS (" in sql:
            return _e2e_execute(database, sql, params)
        return [], 0

    class LineCommentFreeCursor(FakeCursor):
        def execute(self, sql, params=None):
            super().execute(re.sub(r"--[^\n]*", "", sql), params)

    def factory(_dsn):
        connection = FakeConnection(handler)
        connection.fake_cursor = LineCommentFreeCursor(handler)
        return connection

    store = ControlStore("postgresql://test/db", connection_factory=factory)
    try:
        for only_in_progress in (True, False):
            HistoryCampaign(store).reconcile(only_in_progress=only_in_progress)
            result = {
                (row["competition_id"], row["season_id"]): (
                    row["state"], row["discovered"], row["remaining"]
                )
                for row in database.execute(
                    "SELECT competition_id, season_id, state, discovered, remaining "
                    "FROM fbref_control.history_campaign_season"
                )
            }
            assert result[("11", "2025-2026")][0] == "closed"
            assert result[("11", "2025-2026")][2] == 0
            assert result[("12", "2025-2026")][0] == "in_progress"
            assert result[("12", "2025-2026")][2] == 2
            assert result[("13", "2025-2026")] == ("pending", 0, 0)
    finally:
        database.close()


def test_season_snapshot_rejects_multiple_current_rows():
    entries = [
        SeasonRegistryEntry(
            competition_id="9",
            season_id=season,
            canonical_url=f"https://fbref.com/en/comps/9/{season}",
            is_current=True,
        )
        for season in ("2024-2025", "2025-2026")
    ]

    with pytest.raises(ValueError, match="more than one current season"):
        ControlStore._validated_seasons("9", entries)


def test_claim_sql_is_provenance_aware_and_has_no_unscoped_fail_open():
    captured = {}

    def handler(sql, _params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running", "metadata": {}}], 1
        if "SELECT DISTINCT lease_run_id AS run_id" in sql:
            return [], 0
        if "SELECT target_id, claim_token, lease_epoch" in sql:
            return [], 0
        if "SELECT reservation.*" in sql:
            return [], 0
        if "UPDATE fbref_control.fetch_attempt AS attempt" in sql:
            return [], 0
        if "UPDATE fbref_control.run_target AS target" in sql:
            return [], 0
        if "UPDATE fbref_control.page_frontier" in sql and "lease_expires_at <=" in sql:
            return [], 0
        if "SELECT target.target_id" in sql:
            captured["sql"] = sql
            return [], 0
        raise AssertionError(sql)

    store, _ = make_store(handler)
    assert store.claim_targets(str(uuid.uuid4()), "worker-1") == []

    sql = captured["sql"]
    assert "fbref_control.frontier_provenance" in sql
    assert "LEFT JOIN scope_rollup AS scope" in sql
    assert "frontier.page_kind = 'competition_index'" in sql
    assert "scope.scope_count > 0" in sql
    assert "scope.competition_missing" in sql
    assert "scope.has_female" in sql
    assert "scope.has_unknown" in sql
    assert "scope.has_current_season" in sql
    assert "frontier.refresh_policy = 'historical_once'" in sql
    assert "competition.lifecycle_state NOT IN ( 'present', 'missing_once' )" in sql
    assert "NOT (frontier.source_ids ? 'competition_id')" not in sql


def test_scope_reconciliation_reopens_only_its_own_quarantine_and_keeps_evidence():
    statements = []

    def handler(sql, _params):
        if "AS summary_scope_ready" in sql:
            return [{"summary_scope_ready": False}], 1
        statements.append(sql)
        if "SET state = 'queued'" in sql:
            return [{"target_id": "player:1"}, {"target_id": "player:2"}], 2
        if "SET state = 'quarantined'" in sql:
            return [
                {"reason": "female_gender"},
                {"reason": "unresolved_scope"},
            ], 2
        raise AssertionError(sql)

    store, factory = make_store(handler)
    counts = store.reconcile_frontier_scope()

    assert counts == {
        "reopened": 2,
        "quarantined": 2,
        "female_gender": 1,
        "unresolved_scope": 1,
        "total": 2,
    }
    reopen_sql, quarantine_sql = statements
    assert "frontier.last_error_class = 'ScopeQuarantined'" in reopen_sql
    assert "frontier.state NOT IN ('leased', 'dead')" in quarantine_sql
    assert "DELETE" not in " ".join(statements)
    assert "dataset_manifest" not in " ".join(statements)
    assert "fetch_attempt" not in " ".join(statements)
    assert factory.connections[0].committed is True


def test_freshness_sql_and_summary_preserve_exact_stale_intersections():
    run_id = str(uuid.uuid4())
    database = sqlite3.connect(":memory:")
    database.row_factory = sqlite3.Row
    database.execute(
        "CREATE TABLE evaluated_scope (page_kind TEXT, sla_seconds INTEGER, "
        "last_fetched_at TEXT, within_sla INTEGER)"
    )
    # A fresh new target must not cancel an old fetched copy. The old never
    # fetched row is expansion debt; player enrichment stays outside publication.
    database.executemany("INSERT INTO evaluated_scope VALUES (?, ?, ?, ?)", [
        ("schedule", 86400, "2026-08-01", 0),
        ("schedule", 86400, None, 1),
        ("schedule", 86400, None, 0),
        ("player", 2592000, "2026-07-01", 0),
    ])

    def handler(sql, _params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        if "FROM evaluated_scope" in sql:
            # Execute the production aggregate SQL over the four evaluated
            # source states, without PostgreSQL/network or mocked counters.
            select = "SELECT page_kind, max(sla_seconds)" + sql.split(
                "SELECT page_kind, max(sla_seconds)", 1
            )[1]
            rows = [dict(row) for row in database.execute(select)]
            return rows, len(rows)
        return [], 0

    try:
        store, _ = make_store(handler)
        summary = store.get_run_summary(run_id)
    finally:
        database.close()

    schedule = summary["freshness_by_page_kind"]["schedule"]
    assert schedule["stale_targets"] == 2
    assert schedule["never_fetched_targets"] == 2
    assert schedule["stale_never_fetched_targets"] == 1
    assert schedule["aged_targets"] == 1
    assert summary["current_scope_freshness"]["aged_targets"] == 2
    assert summary["publication_scope_freshness"]["aged_targets"] == 1
    for scope in ("current_scope_freshness", "publication_scope_freshness"):
        assert summary[scope]["stale_never_fetched_targets"] == 1
        assert summary[scope]["stale_targets"] == (
            summary[scope]["aged_targets"]
            + summary[scope]["stale_never_fetched_targets"]
        )


def test_run_summary_splits_current_historical_and_crawlable_scope_metrics():
    run_id = str(uuid.uuid4())
    executions = []

    def handler(sql, params):
        executions.append((sql, params))
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if "AS current_pending_match_count" in sql:
            return [{
                "current_pending_match_count": 2,
                "historical_pending_match_count": 400,
            }], 1
        if sql.startswith("SELECT frontier.target_id"):
            return [
                {
                    "target_id": "fbref:match:096e63eb",
                    "competition_id": "602",
                    "season_id": "2025",
                    "state": "queued",
                    "last_error_class": None,
                    "last_error_message": None,
                },
                {
                    "target_id": "fbref:match:7eef879c",
                    "competition_id": "122",
                    "season_id": "2025",
                    "state": "retry",
                    "last_error_class": "ClearanceFailed",
                    "last_error_message": "session lost",
                },
            ], 2
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        if "SELECT gender, count(*) AS count" in sql:
            return [
                {"gender": "male", "count": 10},
                {"gender": "female", "count": 3},
                {"gender": "unknown", "count": 1},
            ], 3
        if "FROM evaluated_scope" in sql:
            return [{
                "page_kind": "match",
                "sla_seconds": 86400,
                "total_targets": 1,
                "fresh_targets": 1,
                "stale_targets": 0,
                "never_fetched_targets": 0,
                "stale_never_fetched_targets": 0,
                "aged_targets": 0,
                "oldest_last_fetched_at": None,
            }], 1
        if "AS crawlable" in sql:
            return [
                {"scope_status": "female_gender", "crawlable": True, "count": 1},
                {"scope_status": "female_gender", "crawlable": False, "count": 7},
                {"scope_status": "eligible_male", "crawlable": True, "count": 20},
            ], 3
        return [], 0

    store, _ = make_store(handler)
    summary = store.get_run_summary(
        run_id,
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="stateful-v4",
    )

    assert summary["promotion_pending_match_count"] == 2
    assert summary["current_pending_match_count"] == 2
    assert summary["historical_pending_match_count"] == 400
    assert summary["current_pending_match_sample"] == [
        {
            "target_id": "fbref:match:096e63eb",
            "competition_id": "602",
            "season_id": "2025",
            "state": "queued",
            "last_error_class": None,
            "last_error_message": None,
        },
        {
            "target_id": "fbref:match:7eef879c",
            "competition_id": "122",
            "season_id": "2025",
            "state": "retry",
            "last_error_class": "ClearanceFailed",
            "last_error_message": "session lost",
        },
    ]
    assert summary["registry_gender_counts"] == {
        "male": 10,
        "female": 3,
        "unknown": 1,
    }
    assert summary["unknown_gender_registry_count"] == 1
    assert summary["frontier_scope_counts"]["female_gender"] == 8
    assert summary["crawlable_frontier_scope_counts"] == {
        "female_gender": 1,
        "eligible_male": 20,
    }
    assert summary["noncrawlable_frontier_scope_counts"] == {
        "female_gender": 7,
    }
    assert summary["current_scope_freshness"]["all_within_sla"] is True
    pending_sql = next(
        sql for sql, _ in executions if "AS current_pending_match_count" in sql
    )
    assert "season.is_current" in pending_sql
    assert "frontier.refresh_policy <> 'historical_once'" in pending_sql
    sample_sql, sample_params = next(
        (sql, params)
        for sql, params in executions
        if sql.startswith("SELECT frontier.target_id")
    )
    assert "ORDER BY frontier.priority DESC" in sample_sql
    assert "frontier.refresh_policy <> 'historical_once'" in sample_sql
    assert "left(frontier.last_error_message, 500)" in sample_sql
    assert "LIMIT %s" in sample_sql
    assert sample_params == (10,)
    freshness_sql = next(
        sql for sql, _ in executions if "FROM evaluated_scope" in sql
    )
    current_scope_sql = freshness_sql.split(
        "), current_scope AS (", 1
    )[1].split("), evaluated_scope AS (", 1)[0]
    normalized_current_scope_sql = " ".join(current_scope_sql.split())
    assert (
        "AND NOT ( frontier.page_kind = 'match' "
        "AND frontier.refresh_policy = 'historical_once' )"
        in normalized_current_scope_sql
    )
    assert "refresh_policy = 'current_completed_once'" in freshness_sql
    assert "state = 'fetched'" in freshness_sql
    assert "state IN ('queued', 'retry', 'leased')" in freshness_sql
    assert "COALESCE( last_fetched_at, created_at )" in freshness_sql


def test_run_summary_separates_concurrent_raw_from_run_owned_raw():
    run_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        if "AS global_sla_overdue_count" in sql:
            captured["sql"] = sql
            captured["params"] = params
            return [{
                "page_kind": "match",
                "run_count": 0,
                "lane_count": 3,
                "lane_sla_overdue_count": 1,
                "global_count": 5,
                "global_sla_overdue_count": 2,
                "run_oldest_raw_at": None,
                "lane_oldest_raw_at": datetime(
                    2026, 7, 15, 12, tzinfo=timezone.utc
                ),
                "global_oldest_raw_at": datetime(
                    2026, 7, 14, 12, tzinfo=timezone.utc
                ),
            }], 1
        return [], 0

    store, _ = make_store(handler)
    summary = store.get_run_summary(
        run_id,
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="stateful-v4",
    )

    assert summary["unprocessed_raw_count"] == 0
    assert summary["unprocessed_raw_by_page_kind"] == {}
    assert summary["recovery_lane_run_type"] == "current"
    assert summary["lane_unprocessed_raw_count"] == 3
    assert summary["lane_unprocessed_raw_sla_overdue_count"] == 1
    assert summary["lane_unprocessed_raw_by_page_kind"]["match"] == {
        "count": 3,
        "sla_overdue_count": 1,
        "oldest_raw_at": datetime(2026, 7, 15, 12, tzinfo=timezone.utc),
    }
    assert summary["global_unprocessed_raw_count"] == 5
    assert summary["global_unprocessed_raw_sla_overdue_count"] == 2
    assert summary["unprocessed_raw_sla_overdue_count"] == 2
    assert summary["global_unprocessed_raw_by_page_kind"]["match"][
        "count"
    ] == 5
    assert "attempt.run_id = %s" in captured["sql"]
    assert "source_run.run_type = %s" in captured["sql"]
    assert captured["sql"].count("%s") == len(captured["params"])
    assert captured["params"][:9] == (
        run_id,
        "[]",
        "current",
        "current",
        86_400,
        86_400,
        run_id,
        "[]",
        "current",
    )


def test_requeue_closes_claimed_attempt_as_cancelled():
    lease = TargetLease(
        attempt_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        target_id="fbref:match:a071faa8",
        logical_refresh_id=str(uuid.uuid4()),
        canonical_url="https://fbref.com/en/matches/a071faa8",
        page_kind="match",
        source_ids={"match_id": "a071faa8"},
        claim_token=str(uuid.uuid4()),
        lease_epoch=4,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=datetime(2026, 7, 14, tzinfo=timezone.utc),
    )
    captured = {}

    def handler(sql, params):
        if "UPDATE fbref_control.page_frontier" in sql:
            return [{"target_id": lease.target_id}], 1
        if "UPDATE fbref_control.run_target" in sql:
            return [], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            captured["sql"] = sql
            captured["params"] = params
            return [], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    assert store.requeue_unfetched_targets([lease]) == 1

    assert "SET status = 'cancelled'" in captured["sql"]
    assert "error_class = 'UnfetchedRequeue'" in captured["sql"]
    assert "finished_at = clock_timestamp()" in captured["sql"]
    assert captured["params"][0] == lease.attempt_id
    assert factory.connections[0].committed is True


def test_session_failure_retries_same_run_and_logical_refresh_immediately():
    lease = TargetLease(
        attempt_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        target_id="fbref:match:7eef879c",
        logical_refresh_id=str(uuid.uuid4()),
        canonical_url="https://fbref.com/en/matches/7eef879c",
        page_kind="match",
        source_ids={"competition_id": "122", "season_id": "2025"},
        claim_token=str(uuid.uuid4()),
        lease_epoch=2,
        attempt_number=1,
        leased_by="live-waves",
        lease_expires_at=datetime(2026, 7, 15, tzinfo=timezone.utc),
    )
    transitions = {}

    def handler(sql, params):
        if "UPDATE fbref_control.page_frontier" in sql:
            transitions["frontier"] = (sql, params)
            return [{"target_id": lease.target_id}], 1
        if "UPDATE fbref_control.run_target" in sql:
            transitions["run_target"] = (sql, params)
            return [], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            transitions["attempt"] = (sql, params)
            return [], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    store.retry_session_fetch(
        lease,
        error_class="ClearanceFailed",
        error_message="warm session rejected",
        http_status=403,
        wire_bytes=1234,
        http_request_count=1,
        http_status_history=[403],
        transport_version="http-v2",
        session_version="clearance-v3",
    )

    frontier_sql, frontier_params = transitions["frontier"]
    assert "SET state = %s" in frontier_sql
    assert "retry_after = CASE WHEN %s THEN NULL ELSE" in frontier_sql
    assert frontier_params[:6] == (
        "retry",
        False,
        0,
        403,
        "ClearanceFailed",
        "warm session rejected",
    )
    run_target_sql, run_target_params = transitions["run_target"]
    assert "SET status = %s" in run_target_sql
    assert run_target_params == (
        "retry",
        lease.run_id,
        lease.target_id,
        lease.logical_refresh_id,
    )
    attempt_sql, attempt_params = transitions["attempt"]
    assert "SET status = 'failed'" in attempt_sql
    assert attempt_params[:7] == (
        403,
        1234,
        None,
        1,
        [403],
        "ClearanceFailed",
        "warm session rejected",
    )
    claim_source = inspect.getsource(ControlStore.claim_targets)
    assert "target.status IN ('pending', 'retry')" in claim_source
    assert "frontier.state IN ('queued', 'retry')" in claim_source
    assert "WHERE logical_refresh_id = %s" in claim_source
    assert factory.connections[0].committed is True


def test_contract_quarantine_is_a_distinct_verdict_from_the_scope_sweep():
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [], 1

    store, factory = make_store(handler)
    applied = store.quarantine_contract_rejected_target(
        "fbref:season:76:2017",
        content_hash="c" * 64,
        reason="schedule_link_missing",
    )

    assert applied is True
    sql = captured["sql"]
    assert "SET state = 'quarantined'" in sql
    assert "next_fetch_at = NULL" in sql
    # A scope sweep reopens only its own verdict, so a parser verdict must not
    # borrow its error class or the next sweep would resurrect the target.
    assert "last_error_class = 'ParseContractQuarantined'" in sql
    assert "ScopeQuarantined" not in sql
    assert "state NOT IN ('leased', 'dead')" in sql
    # Fenced to the rejected bytes: a newer fetch must not be retired on a
    # verdict formed against content it already replaced.
    assert "last_content_hash = %s" in sql
    assert captured["params"] == (
        "schedule_link_missing",
        "fbref:season:76:2017",
        "c" * 64,
    )
    assert "DELETE" not in sql
    assert factory.connections[0].committed is True


def test_contract_quarantine_reports_when_the_target_was_not_retired():
    store, _ = make_store(lambda sql, params: ([], 0))

    assert (
        store.quarantine_contract_rejected_target(
            "fbref:season:76:2017",
            content_hash="c" * 64,
            reason="schedule_link_missing",
        )
        is False
    )


def test_retired_targets_leave_both_the_cohort_and_the_unprocessed_raw_gate():
    cohort = inspect.getsource(ControlStore.list_unprocessed_fetches)
    summary = inspect.getsource(ControlStore.get_run_summary)

    # Raw behind a retired target is out of scope by the same decision that
    # retired it.  Both readers must agree: clearing recovery while the run
    # summary still counts the same bytes only moves the failure downstream.
    assert "frontier.state <> 'quarantined'" in cohort
    assert "attempt.status = 'succeeded'" in cohort
    assert "frontier.state <> 'quarantined'" in summary
    assert "global_sla_overdue_count" in summary


def test_run_summary_excludes_terminal_quarantine_from_all_raw_validation_gates():
    executions = []
    run_id = str(uuid.uuid4())

    def handler(sql, params):
        executions.append((sql, params))
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if "AS missing" in sql:
            return [{"count": 0}], 1
        return [], 0

    store, _ = make_store(handler)
    store.get_run_summary(
        run_id,
        parser_version="page-current",
        typed_parser_version="typed-current",
        stateful_parser_version="discovery-current",
    )

    dataset_sql = next(
        sql for sql, _ in executions
        if "GROUP BY manifest.validation_status" in sql
    )
    unvalidated_sql = next(
        sql for sql, _ in executions if "AS missing" in sql
    )
    raw_sql = next(
        sql for sql, _ in executions if "AS global_sla_overdue_count" in sql
    )
    terminal_scope = (
        "JOIN fbref_control.page_frontier AS frontier "
        "ON frontier.target_id = attempt.target_id"
    )
    terminal_filter = "AND frontier.state <> 'quarantined'"

    for sql in (dataset_sql, unvalidated_sql, raw_sql):
        assert terminal_scope in sql
        assert terminal_filter in sql


BARE_SEASON_URL = "https://fbref.com/en/comps/12/La-Liga-Stats"
DATED_SEASON_URL = (
    "https://fbref.com/en/comps/12/2025-2026/2025-2026-La-Liga-Stats"
)
BARE_STATS_URL = "https://fbref.com/en/comps/12/stats/La-Liga-Stats"
DATED_STATS_URL = (
    "https://fbref.com/en/comps/12/2025-2026/stats/2025-2026-La-Liga-Stats"
)


ROLLED_OVER_REGISTRY = {
    "outgoing_url": DATED_SEASON_URL,
    "current_url": BARE_SEASON_URL,
}


def _rollover_handler(
    installed, *, registry=ROLLED_OVER_REGISTRY, released=True
):
    def handler(sql, params):
        if "FROM fbref_control.page_frontier" in sql and "FOR UPDATE" in sql:
            target_id, canonical_url = params
            rows = [
                dict(row)
                for row in installed
                if row["target_id"] == target_id
                or row["canonical_url"] == canonical_url
            ]
            return rows, len(rows)
        if "AS outgoing_url" in sql:
            return ([dict(registry)], 1) if registry else ([], 0)
        if "UPDATE fbref_control.page_frontier AS outgoing" in sql:
            return [], 1 if released else 0
        if "UPDATE fbref_control.page_frontier SET canonical_url" in sql:
            return [], 1
        if "INSERT INTO fbref_control.page_frontier" in sql:
            return [], 1
        raise AssertionError(sql)

    return handler


def _outgoing_season_row(**overrides):
    row = {
        "target_id": "fbref:season:12:2025-2026",
        "source": "fbref",
        "page_kind": "season",
        "canonical_url": BARE_SEASON_URL,
        "source_ids": {"competition_id": "12", "season_id": "2025-2026"},
        "state": "fetched",
    }
    row.update(overrides)
    return row


def _outgoing_stats_row(**overrides):
    return _outgoing_season_row(**{
        "target_id": "fbref:season_stats:12:2025-2026:standard",
        "page_kind": "season_stats",
        "canonical_url": BARE_STATS_URL,
        "source_ids": {
            "competition_id": "12",
            "season_id": "2025-2026",
            "stat_route": "standard",
        },
        **overrides,
    })


def _incoming_season_target():
    return FrontierTarget(
        target_id="fbref:season:12:2026-2027",
        page_kind="season",
        canonical_url=BARE_SEASON_URL,
        source_ids={"competition_id": "12", "season_id": "2026-2027"},
        refresh_policy="daily",
    )


def _incoming_stats_target():
    return FrontierTarget(
        target_id="fbref:season_stats:12:2026-2027:standard",
        page_kind="season_stats",
        canonical_url=BARE_STATS_URL,
        source_ids={
            "competition_id": "12",
            "season_id": "2026-2027",
            "stat_route": "standard",
        },
        refresh_policy="daily",
    )


def _releases(factory):
    return [
        (sql, params)
        for sql, params in factory.connections[0].fake_cursor.executions
        if sql.startswith("UPDATE fbref_control.page_frontier AS outgoing")
    ]


def _sentinel_parks(factory):
    return [
        (sql, params)
        for sql, params in factory.connections[0].fake_cursor.executions
        if sql.startswith("UPDATE fbref_control.page_frontier SET")
        and "'#superseded:'" in sql
    ]


def _registry_lookups(factory):
    return [
        (sql, params)
        for sql, params in factory.connections[0].fake_cursor.executions
        if "AS outgoing_url" in sql
    ]


def test_rollover_moves_the_outgoing_edition_onto_its_registry_url():
    store, factory = make_store(_rollover_handler([_outgoing_season_row()]))

    store.upsert_frontier_target(_incoming_season_target())

    lookup, lookup_params = _registry_lookups(factory)[0]
    # Never copy a registry row that is itself parked or unpublished, and never
    # take a URL the registry still assigns to the holder.
    assert "strpos(season.canonical_url, '#superseded:') = 0" in lookup
    assert "season.present AND season.lifecycle_state = 'present'" in lookup
    assert "season.canonical_url <> outgoing.canonical_url" in lookup
    assert lookup_params == ("fbref:season:12:2025-2026", BARE_SEASON_URL)

    releases = _releases(factory)
    assert len(releases) == 1
    sql, params = releases[0]
    # The registry is the only authority for the URL an outgoing season moved
    # to: never a sentinel, never a state change that would drop a live target
    # out of its run cohort, never a destination someone else already holds.
    assert "state" not in sql.split(" WHERE ")[0]
    assert "NOT EXISTS" in sql
    # The validators of the URL the target leaves must not survive the move.
    assert "last_etag = NULL" in sql
    # last_content_hash fences the observation already in flight for this
    # target, so the move must not clear it.
    assert "last_content_hash" not in sql
    assert params == (
        DATED_SEASON_URL,
        "fbref:season:12:2025-2026",
        BARE_SEASON_URL,
        DATED_SEASON_URL,
    )


def test_rollover_moves_an_outgoing_subpage_onto_its_derived_url():
    # season_registry addresses seasons, not their stats/schedule subpages, so
    # the outgoing subpage of a rolled-over edition had no destination at all
    # and fell straight through to StateConflict (#1133, comps 23/32/51).
    store, factory = make_store(_rollover_handler([_outgoing_stats_row()]))

    store.upsert_frontier_target(_incoming_stats_target())

    releases = _releases(factory)
    assert len(releases) == 1
    _, params = releases[0]
    assert params == (
        DATED_STATS_URL,
        "fbref:season_stats:12:2025-2026:standard",
        BARE_STATS_URL,
        DATED_STATS_URL,
    )


def test_rollover_release_never_touches_a_leased_holder():
    store, factory = make_store(
        _rollover_handler([_outgoing_season_row(state="leased")])
    )

    with pytest.raises(StateConflict, match="Canonical URL already belongs"):
        store.upsert_frontier_target(_incoming_season_target())
    assert _registry_lookups(factory) == []
    assert _releases(factory) == []


def test_rollover_release_is_limited_to_season_addressed_pages():
    # A squad/player/match address never carries a season segment, so a
    # collision there is a genuine identity clash, not a handover.
    store, factory = make_store(
        _rollover_handler([_outgoing_season_row(page_kind="squad")])
    )

    with pytest.raises(StateConflict, match="Canonical URL already belongs"):
        store.upsert_frontier_target(_incoming_season_target())
    assert _registry_lookups(factory) == []
    assert _releases(factory) == []


def test_a_subpage_without_a_proven_url_shape_is_never_moved():
    # No current season on a bare URL means the competition never proved the
    # segment and slug prefix its dated pages use; guessing them would point a
    # target at a page nobody has seen.
    store, factory = make_store(
        _rollover_handler(
            [_outgoing_stats_row()],
            registry={
                "outgoing_url": DATED_SEASON_URL,
                "current_url": None,
            },
        )
    )

    with pytest.raises(StateConflict, match="Canonical URL already belongs"):
        store.upsert_frontier_target(_incoming_stats_target())
    assert len(_registry_lookups(factory)) == 1
    assert _releases(factory) == []


def test_a_stale_edition_cannot_take_a_url_the_registry_still_assigns():
    store, factory = make_store(
        _rollover_handler([_outgoing_season_row()], released=False)
    )

    # The destination is already held by someone else, so nothing is released
    # and admission fails closed exactly as it did before the rollover fix.
    with pytest.raises(StateConflict, match="Canonical URL already belongs"):
        store.upsert_frontier_target(_incoming_season_target())
    assert len(_releases(factory)) == 1


def test_a_rolled_over_holder_is_moved_rather_than_parked_on_a_sentinel():
    # An out-of-scope edition is quarantined, not deleted.  Parking it on a
    # sentinel would leave it on an address it no longer owns: canonicalisation
    # drops the fragment, so the next fetch would pull the new edition's page
    # under the old edition's identity.
    store, factory = make_store(
        _rollover_handler([_outgoing_stats_row(state="quarantined")])
    )

    store.upsert_frontier_target(_incoming_stats_target())

    assert len(_releases(factory)) == 1
    assert _sentinel_parks(factory) == []


def test_a_holder_the_registry_cannot_place_still_parks_on_the_sentinel():
    # The pre-#949 mis-mints (a /stats/ page minted as season 'stats') have no
    # registry row to move onto, so the sentinel remains their only release.
    store, factory = make_store(
        _rollover_handler(
            [_outgoing_season_row(
                target_id="fbref:season:12:stats",
                state="quarantined",
                source_ids={"competition_id": "12", "season_id": "stats"},
            )],
            registry=None,
        )
    )

    store.upsert_frontier_target(_incoming_season_target())

    assert _releases(factory) == []
    assert len(_sentinel_parks(factory)) == 1


def test_retired_skipped_season_without_dated_registry_url_parks_for_handover():
    holder = _outgoing_season_row(state="skipped")
    store, factory = make_store(_rollover_handler([holder], registry=None))

    store.upsert_frontier_target(_incoming_season_target())

    assert _releases(factory) == []
    assert len(_sentinel_parks(factory)) == 1


@pytest.mark.parametrize(
    "holder, outgoing, current, expected",
    [
        # The season prefix is not the season id: tournament editions label
        # themselves by the year they finish, and the subpage must follow the
        # label its own edition actually uses.
        (
            "https://fbref.com/en/comps/646/keepers/Supercopa-de-Espana-Stats",
            "https://fbref.com/en/comps/646/2024-2025/"
            "2025-Supercopa-de-Espana-Stats",
            "https://fbref.com/en/comps/646/Supercopa-de-Espana-Stats",
            "https://fbref.com/en/comps/646/2024-2025/keepers/"
            "2025-Supercopa-de-Espana-Stats",
        ),
        # A schedule page keeps its own slug, only the prefix is borrowed.
        (
            "https://fbref.com/en/comps/12/schedule/"
            "La-Liga-Scores-and-Fixtures",
            DATED_SEASON_URL,
            BARE_SEASON_URL,
            "https://fbref.com/en/comps/12/2025-2026/schedule/"
            "2025-2026-La-Liga-Scores-and-Fixtures",
        ),
        # Already dated: there is nothing to hand over.
        (
            DATED_STATS_URL,
            DATED_SEASON_URL,
            BARE_SEASON_URL,
            None,
        ),
        # The current season is not on a bare URL, so the shape is unproven.
        (
            BARE_STATS_URL,
            DATED_SEASON_URL,
            "https://fbref.com/en/comps/12/2026-2027/2026-2027-La-Liga-Stats",
            None,
        ),
        # The two registry rows do not describe one competition slug.
        (
            BARE_STATS_URL,
            "https://fbref.com/en/comps/12/2025-2026/2025-2026-Segunda-Stats",
            BARE_SEASON_URL,
            None,
        ),
        # A different host is a different resource, never a handover.
        (
            "https://fbref.com.mirror/en/comps/12/stats/La-Liga-Stats",
            DATED_SEASON_URL,
            BARE_SEASON_URL,
            None,
        ),
    ],
)
def test_dated_subpage_urls_are_read_off_the_registry_never_guessed(
    holder, outgoing, current, expected
):
    assert ControlStore._dated_rollover_subpage_url(
        holder, outgoing, current
    ) == expected


def test_season_reconcile_releases_claimed_urls_before_it_upserts_them():
    fetched_at = datetime(2026, 8, 5, 6, 0, tzinfo=timezone.utc)
    snapshot = str(uuid.uuid4())

    def handler(sql, params):
        if "FROM fbref_control.registry_snapshot" in sql:
            return [{
                "snapshot_id": snapshot,
                "source": "fbref",
                "successful": True,
                "fetched_at": fetched_at,
            }], 1
        if "FROM fbref_control.competition_registry" in sql:
            return [{
                "crawl_state": "active",
                "lifecycle_state": "present",
                "present": True,
            }], 1
        if "max(last_seen_at)" in sql:
            return [{"latest": None}], 1
        return [], 0

    store, factory = make_store(handler)
    store.reconcile_seasons(
        snapshot,
        "12",
        [
            SeasonRegistryEntry(
                competition_id="12",
                season_id="2026-2027",
                canonical_url="https://fbref.com/en/comps/12/La-Liga-Stats",
                is_current=True,
            ),
            SeasonRegistryEntry(
                competition_id="12",
                season_id="2025-2026",
                canonical_url=(
                    "https://fbref.com/en/comps/12/2025-2026/"
                    "2025-2026-La-Liga-Stats"
                ),
            ),
        ],
    )

    statements = [
        sql for sql, _ in factory.connections[0].fake_cursor.executions
    ]
    release = next(
        index
        for index, sql in enumerate(statements)
        if sql.startswith("UPDATE fbref_control.season_registry AS season")
        and "'#superseded:'" in sql
    )
    first_upsert = next(
        index
        for index, sql in enumerate(statements)
        if sql.startswith("INSERT INTO fbref_control.season_registry")
    )
    # UNIQUE (source, canonical_url) is not an upsert arbiter: the handover has
    # to be released before the first row claims a URL someone else still owns.
    assert release < first_upsert
    sql, params = factory.connections[0].fake_cursor.executions[release]
    # The sentinel carries the parked row's own season id, so repeated
    # handovers of one URL can never collide on the constraint they release.
    assert (
        "'#superseded:' || season.competition_id || ':' || season.season_id"
        in sql
    )
    assert params[0] == ["2026-2027", "2025-2026"]
    assert params[2:] == ("fbref", "12")


def test_incomplete_match_raw_is_not_replayed_before_its_fresh_fetch():
    # Recovery skips a shell only while a fresh request owns it -- the same
    # rule as the run gate (#2051 R3). A shell nobody owns (fetched, no
    # pending refetch, e.g. after the old three-try cap) is selected again,
    # so its re-parse schedules a refetch or parks it instead of going
    # overdue for ever. Other failed raw still needs a newer success.
    from scrapers.fbref.control.store import _OWNED_MATCH_SHELL_SQL

    recovery = ' '.join(inspect.getsource(ControlStore.list_unprocessed_fetches).split())
    assert "failed_observed.error_class = 'IncompleteMatchPageError'" not in recovery
    assert 'AND NOT """ + _OWNED_MATCH_SHELL_SQL + """' in recovery
    assert "failed_observed.typed_parser_version = %s" in recovery
    assert "refetch_owner.state IN ('queued', 'retry', 'leased')" in _OWNED_MATCH_SHELL_SQL
    replay = ' '.join(inspect.getsource(ControlStore.list_run_fetches).split())
    assert "OR (observed.status = 'failed' AND observed.error_class = 'IncompleteMatchPageError')" in replay
    frontier = inspect.getsource(ControlStore.get_frontier_target)
    assert "requires_fresh_match_fetch" in frontier
    assert "retry.logical_refresh_id" in frontier and "attempt.status = 'succeeded'" in frontier
def _parse_carryover_evidence():
    return {
        "attempt_id": str(uuid.uuid4()),
        "logical_refresh_id": str(uuid.uuid4()),
        "target_id": "fbref:match:0d4d2370", "content_hash": "a" * 64,
        "raw_manifest_key": "fetches/match.json", "parser_version": "page-v2",
        "typed_parser_version": "typed-v3", "stateful_parser_version": "stateful-v4",
        "error_class": "TrinoConnectionError", "error_message": "failed to cancel query",
        "reason": "deadline_after_transient_trino_failure",
    }


@pytest.mark.parametrize("status", ["failed", "succeeded", "processing", "missing"])
def test_deferred_parse_record_is_atomic_fenced_and_idempotent(status):
    run_id = str(uuid.uuid4())
    evidence = _parse_carryover_evidence()
    metadata = {}
    writes = []

    def handler(sql, params):
        assert sql.count("%s") == len(params or ())
        if "SELECT status, run_type, metadata" in sql:
            assert "FOR UPDATE" in sql
            return [{"status": "running", "run_type": "current", "metadata": metadata}], 1
        if "FOR UPDATE OF observed" in sql:
            assert "attempt.status = 'succeeded'" in sql
            assert "extract(epoch from observed.updated_at)::text AS failed_updated_at" in sql
            assert "attempt.raw_manifest_key = %s" in sql
            assert "observed.content_hash = attempt.content_hash" in sql
            assert params == (run_id, *(evidence[name] for name in (
                "attempt_id", "logical_refresh_id", "target_id", "content_hash",
                "raw_manifest_key", "parser_version", "typed_parser_version",
                "stateful_parser_version",
            )))
            if status == "missing":
                return [], 0
            return [{
                "status": status, "error_class": evidence["error_class"],
                "error_message": evidence["error_message"],
                "failed_updated_at": "2026-10-28 14:21:05+00",
            }], 1
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            writes.append(params)
            return [], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    if status in {"processing", "missing"}:
        with pytest.raises(StateConflict, match="changed before carryover"):
            store.record_deferred_parse_observations(run_id, [evidence])
        assert factory.connections[0].rolled_back
        assert writes == []
    else:
        store.record_deferred_parse_observations(run_id, [evidence])
        store.record_deferred_parse_observations(run_id, [evidence])
        assert len(writes) == (1 if status == "failed" else 0)
        assert all(connection.committed for connection in factory.connections)
        if status == "failed":
            assert metadata["deferred_parse_observations"] == [{
                **evidence, "run_id": run_id,
                "failed_updated_at": "2026-10-28 14:21:05+00",
            }]


def _deferred_errors_store(evidence, metadata):
    def handler(sql, params):
        if "SELECT status, run_type, metadata" in sql:
            return [{"status": "running", "run_type": "current", "metadata": metadata}], 1
        if "FOR UPDATE OF observed" in sql:
            return [{
                "status": "failed", "error_class": evidence["error_class"],
                "error_message": evidence["error_message"],
                "failed_updated_at": "1793197265.000000",
            }], 1
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            return [], 1
        raise AssertionError(sql)

    return make_store(handler)


def test_deferred_parse_record_keeps_every_wave_error_fenced_by_the_last():
    run_id = str(uuid.uuid4())
    first = {"error_class": "TrinoConnectionError", "error_message": "typed cancel"}
    last = {"error_class": "TrinoConnectionError", "error_message": "page cancel"}
    evidence = {
        **_parse_carryover_evidence(), **last, "deferred_errors": [first, last],
    }
    metadata = {}
    store, _ = _deferred_errors_store(evidence, metadata)
    store.record_deferred_parse_observations(run_id, [evidence])
    assert metadata["deferred_parse_observations"] == [{
        **evidence, "run_id": run_id, "failed_updated_at": "1793197265.000000",
    }]


@pytest.mark.parametrize("deferred_errors", [
    [],
    "TrinoConnectionError",
    [{"error_class": "TrinoConnectionError", "error_message": "failed to cancel query"}] * 4,
    [{"error_class": "TrinoConnectionError", "error_message": "failed to cancel query"},
     {"error_class": "TrinoConnectionError", "error_message": "typed cancel"}],
    [{"error_class": "TrinoConnectionError", "error_message": 1}],
    [{"error_class": "TrinoConnectionError", "error_message": "failed to cancel query",
      "extra": "x"}],
], ids=["empty", "not-list", "too-many", "last-differs", "not-text", "extra-key"])
def test_deferred_parse_record_rejects_inconsistent_wave_errors(deferred_errors):
    evidence = {**_parse_carryover_evidence(), "deferred_errors": deferred_errors}
    metadata = {}
    store, factory = _deferred_errors_store(evidence, metadata)
    with pytest.raises(StateConflict, match="Invalid deferred parse errors"):
        store.record_deferred_parse_observations(str(uuid.uuid4()), [evidence])
    assert factory.connections[0].rolled_back
    assert metadata == {}


@pytest.mark.parametrize("retry_status", ["failed", "processing", "changed_error"])
def test_deferred_parse_retry_rechecks_and_refreshes_existing_fence(retry_status):
    run_id = str(uuid.uuid4())
    evidence = _parse_carryover_evidence()
    metadata = {}
    observed = {
        "status": "failed", "error_class": evidence["error_class"],
        "error_message": evidence["error_message"],
        "failed_updated_at": "1793197265.000000",
    }
    writes = []
    locks = []

    def handler(sql, params):
        if "SELECT status, run_type, metadata" in sql:
            assert "FOR UPDATE" in sql
            return [{"status": "running", "run_type": "current", "metadata": metadata}], 1
        if "FOR UPDATE OF observed" in sql:
            locks.append(params)
            return [dict(observed)], 1
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            writes.append(params)
            return [], 1
        raise AssertionError(sql)

    store, factory = make_store(handler)
    store.record_deferred_parse_observations(run_id, [evidence])
    previous = metadata["deferred_parse_observations"]
    observed["failed_updated_at"] = "1793197325.000000"
    if retry_status == "changed_error":
        observed["error_message"] = "another failure"
    else:
        observed["status"] = retry_status

    if retry_status == "failed":
        store.record_deferred_parse_observations(run_id, [evidence])
        assert metadata["deferred_parse_observations"] == [{
            **evidence, "run_id": run_id,
            "failed_updated_at": observed["failed_updated_at"],
        }]
        assert metadata["deferred_parse_observations"] != previous
        assert len(locks) == 2
        assert len(writes) == 2
        store.record_deferred_parse_observations(run_id, [evidence])
        assert len(writes) == 2  # Repeating the same fence stays idempotent.
    else:
        with pytest.raises(StateConflict, match="changed before carryover"):
            store.record_deferred_parse_observations(run_id, [evidence])
        assert factory.connections[-1].rolled_back
        assert metadata["deferred_parse_observations"] == previous
        assert len(locks) == 2
        assert len(writes) == 1


@pytest.mark.parametrize("run_type,acceptance,version,expected", [
    ("current", False, "page-v2", 1),
    ("backfill", False, "page-v2", 1),
    ("replay", False, "page-v2", 0),
    ("publication", False, "page-v2", 0),
    ("current", True, "page-v2", 0),
    ("current", False, "page-v3", 0),
    ("current", False, None, 0),
])
def test_summary_carryover_only_exempts_source_run_with_exact_versions(
    run_type, acceptance, version, expected,
):
    run_id = str(uuid.uuid4())
    evidence = {**_parse_carryover_evidence(), "run_id": run_id}
    captured = {}

    def handler(sql, params):
        assert sql.count("%s") == len(params or ())
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": run_type, "metadata": {
                "acceptance_profile": acceptance,
                "deferred_parse_observations": [evidence],
            }}], 1
        if ") AS missing" in sql:
            captured["missing"] = (sql, params)
            return [{"count": 0}], 1
        if "AS global_sla_overdue_count" in sql:
            captured["raw"] = (sql, params)
        if "SELECT manifest.validation_status" in sql:
            captured["manifest"] = (sql, params)
        return [], 0

    store, _factory = make_store(handler)
    summary = store.get_run_summary(
        run_id, parser_version=version,
        typed_parser_version=None if version is None else "typed-v3",
        stateful_parser_version=None if version is None else "stateful-v4",
    )
    assert summary["deferred_parse_observation_count"] == expected
    missing_sql, missing_params = captured["missing"]
    assert len(json.loads(missing_params[1])) == expected
    assert "AND NOT (EXISTS" in missing_sql
    raw_sql, raw_params = captured["raw"]
    assert raw_sql.count("AND NOT (EXISTS") == 2  # run count and oldest only
    assert json.loads(raw_params[1]) == json.loads(missing_params[1])
    manifest_sql, _ = captured["manifest"]
    assert "manifest.dataset = '__page__'" in manifest_sql
    assert "carried.error_message = left(" not in manifest_sql
    assert "card.value -> 'deferred_errors'" in manifest_sql
    assert "'error_class', card.value ->> 'error_class'" in manifest_sql
    assert "deferred_error.value ->> 'error_class' = manifest.error_class" in manifest_sql


def test_carryover_sql_matches_only_the_exact_still_failed_observation():
    """Execute the PostgreSQL predicate with equivalent SQLite JSON functions."""
    from scrapers.fbref.control.store import _DEFERRED_PARSE_ATTEMPT_SQL

    run_id = str(uuid.uuid4())
    evidence = {
        **_parse_carryover_evidence(), "run_id": run_id,
        "failed_updated_at": "2026-10-28 14:21:05+00",
    }
    connection = sqlite3.connect(":memory:")
    connection.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    connection.create_function("json_contains", 2, lambda haystack, needle: int(any(
        all(row.get(key) == value for key, value in json.loads(needle)[0].items())
        for row in json.loads(haystack)
    )))
    observation_columns = [
        "logical_refresh_id", "parser_version", "typed_parser_version",
        "stateful_parser_version", "updated_at", "status",
    ]
    attempt_columns = [
        "run_id", "attempt_id", "logical_refresh_id", "target_id", "content_hash",
        "raw_manifest_key",
    ]
    connection.execute("CREATE TABLE fbref_control.observation_processing (" +
                       ", ".join(name + " TEXT" for name in observation_columns) + ")")
    connection.execute("CREATE TABLE attempt (" +
                       ", ".join(name + " TEXT" for name in attempt_columns) + ")")
    connection.execute("INSERT INTO fbref_control.observation_processing VALUES (?,?,?,?,?,?)", (
        *(evidence[name] for name in observation_columns[:4]),
        evidence["failed_updated_at"], "failed",
    ))
    connection.execute("INSERT INTO attempt VALUES (?,?,?,?,?,?)", tuple(
        evidence[name] for name in attempt_columns
    ))
    assert "extract(epoch from carried.updated_at)::text" in _DEFERRED_PARSE_ATTEMPT_SQL
    predicate = _DEFERRED_PARSE_ATTEMPT_SQL.replace(
        "extract(epoch from carried.updated_at)", "carried.updated_at",
    ).replace("::text", "").replace(
        "%s::jsonb @> jsonb_build_array(jsonb_build_object(",
        "json_contains(?, json_array(json_object(",
    ).replace("jsonb_build", "json").replace("))\n)", ")))\n)")
    query = "SELECT " + predicate + " FROM attempt"
    assert connection.execute(query, (json.dumps([evidence]),)).fetchone() == (1,)
    for key in evidence.keys() - {"error_class", "error_message", "reason"}:
        altered = {**evidence, key: "other"}
        assert connection.execute(query, (json.dumps([altered]),)).fetchone() == (0,), key
    for status in ("processing", "succeeded"):
        connection.execute("UPDATE fbref_control.observation_processing SET status = ?", (status,))
        assert connection.execute(query, (json.dumps([evidence]),)).fetchone() == (0,)
    connection.close()


def _count_deferred_match_manifests(run_id, control):
    """Run the store's manifest aggregation over the replay's actual records."""
    captured = {}
    evidence = control.run["metadata"]["deferred_parse_observations"]
    evidence = [{**row, "failed_updated_at": "1793197265.000000"} for row in evidence]

    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_type": "current", "metadata": {
                "deferred_parse_observations": evidence,
            }}], 1
        if "SELECT manifest.validation_status" in sql:
            assert "%" not in sql.replace("%s", "").replace("%%", "")
            captured.update(sql=sql, params=params)
        return [], 0

    store, _ = make_store(handler)
    store.get_run_summary(
        run_id, parser_version=evidence[0]["parser_version"],
        typed_parser_version=evidence[0]["typed_parser_version"],
        stateful_parser_version=evidence[0]["stateful_parser_version"],
    )
    with sqlite3.connect(":memory:") as db:
        db.execute("ATTACH DATABASE ':memory:' AS fbref_control")
        db.create_function("json_contains", 2, lambda haystack, needle: int(any(
            all(row.get(key) == value for key, value in json.loads(needle)[0].items())
            for row in json.loads(haystack)
        )))
        tables = {
            "fetch_attempt": [{**row, "status": "succeeded", "lease_epoch": 1}
                              for row in evidence],
            "page_frontier": [{"target_id": row["target_id"], "state": "fetched",
                               "last_error_class": None} for row in evidence],
            "observation_processing": [{
                **evidence[0], **next(iter(control.observations.values())),
                "updated_at": evidence[0]["failed_updated_at"],
            }],
            "dataset_manifest": control.manifests,
        }
        db.execute("CREATE TABLE fbref_control.incomplete_match_refetch "
                   "(target_id TEXT, attempts TEXT, logical_refresh_id TEXT, exhausted_at TEXT)")
        for name, rows in tables.items():
            columns = sorted(set().union(*(row.keys() for row in rows)))
            db.execute(f"CREATE TABLE fbref_control.{name} (" +
                       ", ".join(column + " TEXT" for column in columns) + ")")
            db.executemany(f"INSERT INTO fbref_control.{name} VALUES (" +
                           ",".join("?" for _ in columns) + ")", [
                               tuple(
                                   json.dumps(value) if isinstance(value, list) else value
                                   for value in (row.get(column) for column in columns)
                               ) for row in rows
                           ])
        # Only PostgreSQL syntax is translated; joins, filters, fences and
        # GROUP BY are the production query captured above.
        sql = captured["sql"].replace(
            "extract(epoch from carried.updated_at)", "carried.updated_at",
        ).replace("::text", "").replace(
            "%s::jsonb @> jsonb_build_array(jsonb_build_object(",
            "json_contains(?, json_array(json_object(",
        ).replace("jsonb_build", "json").replace(
            "'failed_updated_at', carried.updated_at )) )",
            "'failed_updated_at', carried.updated_at ))) )",
        ).replace(
            "jsonb_array_elements(%s::jsonb) AS card(value)", "json_each(%s) AS card",
        ).replace(
            "CROSS JOIN LATERAL jsonb_array_elements(", "CROSS JOIN json_each(",
        ).replace(" AS deferred_error(value)", " AS deferred_error").replace(
            "left(manifest.error_message, 2000)",
            "substr(manifest.error_message, 1, 2000)",
        ).replace("%s", "?").replace("%%", "%")
        return dict(db.execute(sql, captured["params"]).fetchall())


@pytest.mark.parametrize("unrelated", [None, "error_message", "parse_status", "parser_version", "dataset"])
@pytest.mark.parametrize("batch_persist_enabled", [False, True])
def test_deadline_typed_writer_failure_uses_real_manifest_counts(
    tmp_path, unrelated, batch_persist_enabled,
):
    from trino.exceptions import TrinoConnectionError
    from tests.unit.scrapers.test_fbref_pipeline import (
        _deadline_match_run, _settings, FakeWriter, RunValidationError,
        PAGE_DOCUMENT_VERSION,
    )

    control, pipeline, run_id, _, _ = _deadline_match_run(tmp_path)
    pipeline.generic_writer = FakeWriter()
    pipeline.batch_persist_enabled = batch_persist_enabled

    def fail(*_args, **_kwargs):
        raise TrinoConnectionError("failed to cancel typed query")

    pipeline.typed_adapter.writer.persist_match = fail
    result = pipeline.run_live_waves(
        run_id, worker_id="typed-worker", page_kinds=["match"],
        settings=_settings(), deadline_monotonic=5.0,
    )
    assert result.deadline_reached
    assert result.parse.deferred_parse_failures == [
        "fbref:match:0d4d2370:TrinoConnectionError"
    ]
    failed = [row for row in control.manifests
              if row["dataset"].startswith("typed:") and row["validation_status"] == "failed"]
    assert failed
    if unrelated:
        other = {**failed[0], "dataset": "typed:independent"}
        other[unrelated] = {
            "error_message": "independent data failure", "parse_status": "failed",
            "parser_version": PAGE_DOCUMENT_VERSION, "dataset": "independent",
        }[unrelated]
        control.manifests.append(other)
    counts = _count_deferred_match_manifests(run_id, control)
    assert counts.get("failed", 0) == (1 if unrelated else 0)
    summary = control.get_run_summary
    control.get_run_summary = lambda *a, **kw: {
        **summary(*a, **kw), "dataset_validation_counts": counts,
    }
    if unrelated:
        with pytest.raises(RunValidationError, match="failed_dataset_manifests"):
            pipeline.validate_and_finish(run_id, publication_eligible=False)
    else:
        pipeline.validate_and_finish(run_id, publication_eligible=False)


@pytest.mark.parametrize("unrelated", [False, True])
def test_deadline_second_wave_error_keeps_first_wave_typed_manifests_exempt(
    tmp_path, unrelated,
):
    """Wave 1 typed write fails A, wave 2 page write fails B, then deadline (#1915)."""
    from trino.exceptions import TrinoConnectionError
    from tests.unit.scrapers.test_fbref_pipeline import (
        _deadline_match_run, _settings, _FlakyTrinoWriter, RunValidationError,
    )

    control, pipeline, run_id, _, _ = _deadline_match_run(tmp_path)
    typed_error = TrinoConnectionError("failed to cancel typed query")
    page_error = TrinoConnectionError("failed to cancel page query")
    pipeline.generic_writer = _FlakyTrinoWriter([])
    persist_match = pipeline.typed_adapter.writer.persist_match

    def typed_fails_once(*args, **kwargs):
        # The next wave fails earlier, on the page write, with another text.
        pipeline.generic_writer.errors.append(page_error)
        pipeline.typed_adapter.writer.persist_match = persist_match
        raise typed_error

    pipeline.typed_adapter.writer.persist_match = typed_fails_once
    ticks = iter([0.0, 0.0, 10.0])
    pipeline.monotonic = lambda: next(ticks)
    result = pipeline.run_live_waves(
        run_id, worker_id="typed-worker", page_kinds=["match"],
        settings=_settings(), deadline_monotonic=5.0,
    )
    assert result.deadline_reached
    assert result.batches == 2
    assert result.parse.deferred_parse_failures == [
        "fbref:match:0d4d2370:TrinoConnectionError"
    ] * 2
    evidence = control.run["metadata"]["deferred_parse_observations"]
    assert len(evidence) == 1
    assert evidence[0]["error_message"] == str(page_error)
    assert evidence[0]["deferred_errors"] == [
        {"error_class": "TrinoConnectionError", "error_message": str(typed_error)},
        {"error_class": "TrinoConnectionError", "error_message": str(page_error)},
    ]
    failed = [row for row in control.manifests if row["validation_status"] == "failed"]
    assert {row["error_message"] for row in failed} == {
        str(typed_error), str(page_error),
    }
    if unrelated:
        typed = next(row for row in failed if row["dataset"].startswith("typed:"))
        control.manifests.append({
            **typed, "dataset": "typed:independent", "error_class": "ValueError",
        })
    counts = _count_deferred_match_manifests(run_id, control)
    assert counts.get("failed", 0) == (1 if unrelated else 0)
    summary = control.get_run_summary
    control.get_run_summary = lambda *a, **kw: {
        **summary(*a, **kw), "dataset_validation_counts": counts,
    }
    if unrelated:
        with pytest.raises(RunValidationError, match="failed_dataset_manifests=1"):
            pipeline.validate_and_finish(run_id, publication_eligible=False)
    else:
        pipeline.validate_and_finish(run_id, publication_eligible=False)


def _shell_lag_db():
    """SQLite tables for the plain-SQL #2050/#2051 predicates."""
    database = sqlite3.connect(":memory:")
    database.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    database.execute(
        "CREATE TABLE fbref_control.observation_processing (logical_refresh_id TEXT, "
        "parser_version TEXT, typed_parser_version TEXT, stateful_parser_version TEXT, "
        "status TEXT, generic_status TEXT, typed_status TEXT, stateful_status TEXT, "
        "validation_status TEXT, error_class TEXT, updated_at TEXT)"
    )
    database.execute(
        "CREATE TABLE fbref_control.fetch_attempt (target_id TEXT, "
        "logical_refresh_id TEXT, lease_epoch INTEGER, status TEXT)"
    )
    database.execute(
        "CREATE TABLE fbref_control.page_frontier (target_id TEXT, state TEXT, "
        "last_error_class TEXT)"
    )
    database.execute(
        "CREATE TABLE fbref_control.incomplete_match_refetch (target_id TEXT, "
        "attempts INTEGER, logical_refresh_id TEXT, exhausted_at TEXT)"
    )
    return database


def _observe(database, refresh, versions, status, *, error_class=None, at="2026-10-01"):
    database.execute(
        "INSERT INTO fbref_control.observation_processing VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (refresh, *versions, status,
         *(("succeeded", "succeeded", "skipped", "succeeded") if status == "succeeded"
           else ("failed", "failed", "failed", "failed")),
         error_class, at),
    )


def test_parser_version_lag_is_prior_success_without_later_failure():
    """#2050: only raw an older parser already parsed is version lag."""
    from scrapers.fbref.control.store import _PARSER_VERSION_LAG_SQL

    old, new = ("page-v4", "typed-v4", "disc-v6"), ("page-v4", "typed-v5", "disc-v6")
    database = _shell_lag_db()
    _observe(database, "lag", old, "succeeded")
    _observe(database, "fresh-failed", old, "failed")
    _observe(database, "refused", old, "succeeded", at="2026-10-01")
    _observe(database, "refused", new, "failed", at="2026-10-31")
    for refresh in ("lag", "never-parsed", "fresh-failed", "refused"):
        database.execute(
            "INSERT INTO fbref_control.fetch_attempt VALUES (?,?,?,?)",
            ("t-" + refresh, refresh, 1, "succeeded"),
        )
    rows = dict(database.execute(
        "SELECT attempt.logical_refresh_id, " + _PARSER_VERSION_LAG_SQL
        + " FROM fbref_control.fetch_attempt AS attempt"
    ).fetchall())
    database.close()

    assert rows == {"lag": 1, "never-parsed": 0, "fresh-failed": 0, "refused": 0}


def test_owned_match_shell_requires_live_refetch_or_newer_fetch():
    """#2051: a shell is settled only while a fresh request owns its target."""
    from scrapers.fbref.control.store import _OWNED_MATCH_SHELL_SQL

    current = ("page-v4", "typed-v5", "disc-v6")
    database = _shell_lag_db()
    cases = {
        # refresh: (frontier state, refetch row, newer succeeded fetch, error)
        "scheduled": ("retry", True, False, "IncompleteMatchPageError"),
        "superseded": ("fetched", False, True, "IncompleteMatchPageError"),
        "lost": ("fetched", True, False, "IncompleteMatchPageError"),
        "never_scheduled": ("retry", False, False, "IncompleteMatchPageError"),
        "other_error": ("retry", True, False, "TypedBronzeError"),
        # Parked after its refetch window: an explicit verdict, not a failure.
        "parked": ("fetched", "exhausted", False, "IncompleteMatchPageError"),
    }
    for refresh, (state, refetch, newer, error) in cases.items():
        target = "t-" + refresh
        database.execute("INSERT INTO fbref_control.page_frontier VALUES (?,?,?)", (
            target, state,
            "IncompleteMatchExhausted" if refetch == "exhausted" else None,
        ))
        database.execute("INSERT INTO fbref_control.fetch_attempt VALUES (?,?,?,?)",
                         (target, refresh, 1, "succeeded"))
        if refetch:
            database.execute(
                "INSERT INTO fbref_control.incomplete_match_refetch VALUES (?,?,?,?)",
                (target, 1, refresh,
                 "2026-11-01" if refetch == "exhausted" else None),
            )
        if newer:
            database.execute("INSERT INTO fbref_control.fetch_attempt VALUES (?,?,?,?)",
                             (target, refresh + "-newer", 2, "succeeded"))
        _observe(database, refresh, current, "failed", error_class=error)
    # The same shell on an older parser generation is not this run's verdict.
    database.execute("INSERT INTO fbref_control.page_frontier VALUES ('t-old', 'retry', NULL)")
    database.execute("INSERT INTO fbref_control.fetch_attempt VALUES ('t-old', 'old', 1, 'succeeded')")
    database.execute("INSERT INTO fbref_control.incomplete_match_refetch VALUES ('t-old', 1, 'old', NULL)")
    _observe(database, "old", ("page-v4", "typed-v4", "disc-v6"), "failed",
             error_class="IncompleteMatchPageError")
    rows = dict(database.execute(
        "SELECT attempt.logical_refresh_id, "
        + _OWNED_MATCH_SHELL_SQL.replace("%s", "?")
        + " FROM fbref_control.fetch_attempt AS attempt WHERE attempt.lease_epoch = 1",
        current,
    ).fetchall())
    database.close()

    assert rows == {
        "scheduled": 1, "superseded": 1, "lost": 0, "never_scheduled": 0,
        "other_error": 0, "parked": 1, "old": 0,
    }


def test_run_summary_splits_version_lag_from_lane_sla_and_hides_owned_shells():
    run_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        assert sql.count("%s") == len(params or ())
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if ") AS missing" in sql:
            captured["missing"] = sql
            return [{"count": 0}], 1
        if "SELECT manifest.validation_status" in sql:
            captured["manifest"] = sql
        if "AS global_sla_overdue_count" in sql:
            captured["raw"] = (sql, params)
            return [{
                "page_kind": "match", "run_count": 0, "lane_count": 51_060,
                "lane_sla_overdue_count": 0, "global_count": 63_120,
                "global_sla_overdue_count": 2, "run_oldest_raw_at": None,
                "lane_oldest_raw_at": None, "global_oldest_raw_at": None,
                "lane_version_lag_count": 51_058, "global_version_lag_count": 63_118,
            }], 1
        if sql.startswith("SELECT count(*) FILTER ( WHERE frontier.state IN"):
            captured["shells"] = params
            return [{"pending_count": 35, "exhausted_count": 5}], 1
        return [], 0

    store, _ = make_store(handler)
    summary = store.get_run_summary(
        run_id, parser_version="page-v4", typed_parser_version="typed-v5",
        stateful_parser_version="disc-v6",
    )

    raw_sql, raw_params = captured["raw"]
    select_list = raw_sql.split(" FROM fbref_control.fetch_attempt AS attempt", 1)[0]
    run_filter = select_list.split("AS run_count", 1)[0]
    lane_sla = select_list.split("AS lane_count,", 1)[1].split("AS lane_sla_overdue_count", 1)[0]
    global_sla = select_list.split("AS global_count,", 1)[1].split("AS global_sla_overdue_count", 1)[0]
    # The run's own raw stays an error; only the SLA counts drop version lag.
    assert "version_lag" not in run_filter
    assert "NOT version_lag.lagging" in lane_sla
    assert "NOT version_lag.lagging" in global_sla
    assert "CROSS JOIN LATERAL ( SELECT EXISTS ( SELECT 1 FROM fbref_control.observation_processing AS prior" in raw_sql
    assert raw_params.count("typed-v5") == 4
    for sql in (raw_sql, captured["missing"], captured["manifest"]):
        assert "shell.error_class = 'IncompleteMatchPageError'" in sql
    assert summary["parser_version_lag_raw_count"] == 51_058
    assert summary["parser_version_lag_raw_by_page_kind"] == {"match": 51_058}
    assert summary["global_parser_version_lag_raw_count"] == 63_118
    assert summary["lane_unprocessed_raw_sla_overdue_count"] == 0
    assert summary["incomplete_match_refetch_pending_count"] == 35
    assert summary["incomplete_match_exhausted_count"] == 5
    assert captured["shells"] is None



def _settle_store(state, refetch_row, latest_refresh, newer=True):
    executions = []
    refresh = "11111111-1111-1111-1111-111111111111"

    def handler(sql, params):
        executions.append((sql, params))
        if sql.startswith("SELECT state, last_content_hash FROM fbref_control.page_frontier"):
            return [{"state": state, "last_content_hash": "h"}], 1
        if sql.startswith("SELECT logical_refresh_id, content_hash FROM fbref_control.fetch_attempt"):
            return [{"logical_refresh_id": latest_refresh, "content_hash": "h"}], 1
        if "JOIN fbref_control.fetch_attempt AS newer" in sql:
            return ([{"?column?": 1}], 1) if newer else ([], 0)
        if "FROM fbref_control.incomplete_match_refetch AS retry" in sql:
            assert params == (7, "fbref:match:98c42514")
            return ([refetch_row], 1) if refetch_row else ([], 0)
        if sql.startswith("UPDATE fbref_control.page_frontier SET state = 'fetched'"):
            return [], 1
        if sql.startswith("UPDATE fbref_control.incomplete_match_refetch SET exhausted_at"):
            return [], 1
        raise AssertionError(sql)

    store, _ = make_store(handler)
    verdict = store.settle_unscheduled_incomplete_match(
        "fbref:match:98c42514", content_hash="h", logical_refresh_id=refresh,
    )
    return verdict, executions


REFRESH = "11111111-1111-1111-1111-111111111111"
OTHER = "22222222-2222-2222-2222-222222222222"


def _refetch(refresh=OTHER, *, exhausted=False, window_spent=False, state="fetched"):
    return {"attempts": 9, "logical_refresh_id": refresh, "exhausted": exhausted,
            "window_spent": window_spent, "state": state}


def test_settle_parks_shell_after_refetch_window_as_non_terminal_verdict():
    """#2051 R2: no terminal quarantine; the next fetch opens a new window."""
    verdict, executions = _settle_store("retry", _refetch(window_spent=True), REFRESH)
    assert verdict == "exhausted"
    (park_sql, park_params), (mark_sql, mark_params) = executions[-2:]
    assert "state = 'fetched', next_fetch_at = NULL" in park_sql
    assert "last_error_class = 'IncompleteMatchExhausted'" in park_sql
    assert "quarantined" not in park_sql.split("WHERE", 1)[0]
    assert "last_content_hash = %s" in park_sql
    assert park_params == (
        "incomplete_match_exhausted:attempts=9", "fbref:match:98c42514", "h",
    )
    assert "exhausted_at = clock_timestamp(), logical_refresh_id = %s" in mark_sql
    assert mark_params == (REFRESH, "fbref:match:98c42514")


@pytest.mark.parametrize(("case", "expected"), [
    ("replay_of_scheduled_raw", "scheduled"),
    ("replay_of_parked_raw", "already_exhausted"),
    ("newer_fetch", "superseded"),
    ("stale_without_newer_fetch", None),
    ("window_open", None),
    ("parked_other_raw", None),
    ("no_refetch_row", None),
    ("leased", None),
])
def test_settle_unscheduled_shell_owners_and_loud_cases(case, expected):
    state, row, latest, newer = {
        "replay_of_scheduled_raw": ("retry", _refetch(REFRESH, state="retry"), REFRESH, False),
        "replay_of_parked_raw": ("fetched", _refetch(REFRESH, exhausted=True, window_spent=True),
                                 REFRESH, False),
        "newer_fetch": ("fetched", None, OTHER, True),
        "stale_without_newer_fetch": ("fetched", None, OTHER, False),
        "window_open": ("fetched", _refetch(), REFRESH, False),
        "parked_other_raw": ("fetched", _refetch(exhausted=True, window_spent=True), REFRESH, False),
        "no_refetch_row": ("fetched", None, REFRESH, False),
        "leased": ("leased", None, REFRESH, False),
    }[case]
    verdict, executions = _settle_store(state, row, latest, newer)
    assert verdict == expected
    assert not any(sql.startswith("UPDATE") for sql, _ in executions)


def test_version_reparse_takes_only_the_newest_raw_of_a_target():
    """#1332: superseded raw of a target is never re-parsed."""
    from scrapers.fbref.control.store import _LATEST_RAW_ATTEMPT_SQL

    database = sqlite3.connect(":memory:")
    database.execute("ATTACH DATABASE ':memory:' AS fbref_control")
    database.execute(
        "CREATE TABLE fbref_control.fetch_attempt (attempt_id TEXT, "
        "target_id TEXT, lease_epoch INTEGER, attempt_number INTEGER, "
        "status TEXT, raw_manifest_key TEXT, content_hash TEXT)"
    )
    rows = [
        ("old", "a", 1, 1, "succeeded", "raw", "h"),
        ("newest", "a", 2, 1, "succeeded", "raw", "h"),
        ("failed-later", "a", 3, 1, "failed", None, None),
        ("retry-1", "b", 5, 1, "succeeded", "raw", "h"),
        ("retry-2", "b", 5, 2, "succeeded", "raw", "h"),
        ("only", "c", 1, 1, "succeeded", "raw", "h"),
    ]
    database.executemany(
        "INSERT INTO fbref_control.fetch_attempt VALUES (?,?,?,?,?,?,?)", rows
    )
    latest = {
        row[0]
        for row in database.execute(
            "SELECT attempt.attempt_id FROM fbref_control.fetch_attempt "
            "AS attempt WHERE attempt.status = 'succeeded' AND "
            + _LATEST_RAW_ATTEMPT_SQL
        )
    }
    database.close()

    assert latest == {"newest", "retry-2", "only"}


def test_version_reparse_selector_orders_current_lane_and_newest_season_first():
    from scrapers.fbref.control.store import (
        _LATEST_RAW_ATTEMPT_SQL,
        _PARSER_VERSION_LAG_SQL,
    )

    captured = {}

    def handler(sql, params):
        captured["sql"], captured["params"] = sql, params
        return [], 0

    store, _ = make_store(handler)
    assert store.list_version_lagging_fetches(
        parser_version="page-v4",
        typed_parser_version="typed-v5",
        stateful_parser_version="disc-v6",
        page_kinds=["match", "squad"],
        limit=100,
    ) == []

    sql = captured["sql"]
    assert " ".join(_LATEST_RAW_ATTEMPT_SQL.split()) in sql
    assert " ".join(_PARSER_VERSION_LAG_SQL.split()) in sql
    assert "source_run.run_type AS source_run_type" in sql
    assert "source_run.run_type IN ('current', 'backfill')" in sql
    assert "frontier.state <> 'quarantined'" in sql
    assert "observed.validation_status = 'succeeded'" in sql
    assert sql.split("ORDER BY ", 1)[1] == (
        "(source_run.run_type = 'current') DESC, "
        "frontier.source_ids->>'season_id' DESC NULLS LAST, "
        "frontier.page_kind, COALESCE( attempt.finished_at, "
        "attempt.started_at ) DESC, attempt.attempt_id LIMIT %s"
    )
    assert captured["params"] == (
        "fbref", ["match", "squad"], ["match", "squad"],
        "page-v4", "typed-v5", "disc-v6", 100,
    )
    assert store.list_version_lagging_fetches(
        parser_version="page-v4",
        typed_parser_version="typed-v5",
        stateful_parser_version="disc-v6",
        page_kinds=[],
    ) == []
    with pytest.raises(ValueError, match="limit"):
        store.list_version_lagging_fetches(
            parser_version="page-v4",
            typed_parser_version="typed-v5",
            stateful_parser_version="disc-v6",
            limit=1001,
        )


def test_match_detail_coverage_combines_positive_and_exhausted_evidence():
    executions = []

    def handler(sql, params):
        if sql.startswith("WITH populated AS"):
            executions.append((sql, params))
            return ([
                {"dataset": "typed:match_events", "populated_match_count": 0,
                 "exhausted_match_count": 2},
                {"dataset": "typed:lineups", "populated_match_count": 3,
                 "exhausted_match_count": 2},
            ], 2)
        raise AssertionError(sql)

    store, _ = make_store(handler)
    coverage = store.match_detail_coverage("45")

    assert coverage == {
        "match_events": {"populated_match_count": 0, "exhausted_match_count": 2},
        "lineups": {"populated_match_count": 3, "exhausted_match_count": 2},
    }
    assert executions[0][1] == ("45", "45")
    assert "manifest.availability = 'available'" in executions[0][0]
    assert "manifest.row_count > 0" in executions[0][0]
    assert "retry.exhausted_at IS NOT NULL" in executions[0][0]
    assert "frontier.last_error_class = 'IncompleteMatchExhausted'" in executions[0][0]
    assert "frontier.source_ids ->> 'competition_id' = %s" in executions[0][0]


def test_history_scoped_recovery_still_admits_lane_unprocessed_raw_sla_debt():
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [], 0

    store, _ = make_store(handler)
    history_run_id = str(uuid.uuid4())
    assert (
        store.list_unprocessed_fetches(
            run_type="backfill",
            parser_version="page-v6",
            typed_parser_version="typed-v8",
            stateful_parser_version="disc-v2",
            page_kinds=["season", "squad"],
            limit=4,
            history_run_id=history_run_id,
            include_version_lag=True,
        )
        == []
    )
    normalized_sql = " ".join(captured["sql"].split())
    assert "AND (%s::uuid IS NULL OR NOT EXISTS (" in normalized_sql
    assert "OR EXISTS ( SELECT 1 FROM fbref_control.crawl_run campaign_run" in normalized_sql
    assert captured["params"].count(history_run_id) == 2
    assert captured["params"][-1] == 4
    source = " ".join(inspect.getsource(ControlStore.list_unprocessed_fetches).split())
    assert 'AND (%s::uuid IS NULL OR NOT """ + _PARSER_VERSION_LAG_SQL + """ OR EXISTS (' in source


def test_list_unprocessed_fetches_defaults_to_sla_debt_only_for_history_slices():
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [], 0

    store, _ = make_store(handler)
    history_run_id = str(uuid.uuid4())
    assert (
        store.list_unprocessed_fetches(
            run_type="backfill",
            parser_version="page-v6",
            typed_parser_version="typed-v8",
            stateful_parser_version="disc-v2",
            page_kinds=["season", "squad"],
            limit=4,
            history_run_id=history_run_id,
        )
        == []
    )
    normalized_sql = " ".join(captured["sql"].split())
    assert "AND NOT EXISTS ( SELECT 1 FROM fbref_control.observation_processing AS prior" in normalized_sql
    assert "campaign_run" not in normalized_sql
    assert "ORDER BY COALESCE(" in normalized_sql
    assert history_run_id not in captured["params"]
    assert captured["params"][-1] == 4
    with pytest.raises(ValueError, match="include_version_lag"):
        store.list_unprocessed_fetches(
            run_type="backfill",
            parser_version="page-v6",
            typed_parser_version="typed-v8",
            stateful_parser_version="disc-v2",
            include_version_lag="false",
        )


def test_get_run_summary_disables_parallel_workers_locally_before_aggregates():
    run_id = str(uuid.uuid4())
    seen_sql = []

    def handler(sql, params):
        seen_sql.append(" ".join(sql.split()))
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        return [], 0

    store, _ = make_store(handler)
    summary = store.get_run_summary(run_id)
    assert summary is not None
    set_idx = seen_sql.index("SET LOCAL max_parallel_workers_per_gather = 0")
    gender_idx = next(
        idx for idx, s in enumerate(seen_sql) if "fbref_control.page_scope_summary" in s
    )
    assert set_idx < gender_idx

    # Missing run returns None without running SET LOCAL or summary aggregates.
    missing_sql = []
    missing_store, _ = make_store(
        lambda sql, params: (missing_sql.append(" ".join(sql.split())), ([], 0))[1]
    )
    assert missing_store.get_run_summary(run_id) is None
    assert "SET LOCAL max_parallel_workers_per_gather = 0" not in missing_sql
