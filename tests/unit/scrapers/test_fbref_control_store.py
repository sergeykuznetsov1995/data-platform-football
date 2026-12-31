import inspect
import json
import uuid
from datetime import datetime, timezone

import pytest

from scrapers.fbref.control import (
    BudgetExceeded,
    CohortTarget,
    ControlStore,
    ControlStoreConfigError,
    MigrationError,
    StateConflict,
    TargetLease,
    make_budget_reservation_id,
    make_clearance_tail_reservation_id,
    make_control_run_id,
    make_logical_refresh_id,
    resolve_control_db_uri,
)
from scrapers.fbref.control.migrations import MIGRATIONS
from scrapers.fbref.control.store import (
    _FRONTIER_SCOPE_CTE,
    _frontier_scope_cte_for_candidates,
)
from scrapers.fbref.policy import (
    DISCOVERY_SPINE_PAGE_KINDS,
    OTHER_PUBLICATION_CRITICAL_PAGE_KINDS,
    PUBLICATION_FRESHNESS_PAGE_KINDS,
    PUBLICATION_REQUIRED_PAGE_KINDS,
)
from scrapers.fbref.settings import (
    DEFAULT_DOMAIN_INTERVAL_SECONDS,
    MIN_DOMAIN_INTERVAL_SECONDS,
)


class FakeCursor:
    def __init__(self, handler):
        self.handler = handler
        self.rows = []
        self.rowcount = 0
        self.description = None
        self.executions = []
        self.closed = False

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
        self.closed = True


class FakeConnection:
    def __init__(self, handler):
        self.fake_cursor = FakeCursor(handler)
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self, **_kwargs):
        return self.fake_cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class FakeFactory:
    def __init__(self, handler):
        self.handler = handler
        self.connections = []

    def __call__(self, _dsn):
        connection = FakeConnection(self.handler)
        self.connections.append(connection)
        return connection


def test_domain_throttle_default_cannot_bypass_the_source_minimum():
    default = inspect.signature(ControlStore.reserve_domain_slot).parameters[
        "interval_seconds"
    ].default
    assert default == DEFAULT_DOMAIN_INTERVAL_SECONDS
    store = ControlStore("postgresql://airflow:pw@postgres/airflow")
    with pytest.raises(ValueError, match="source minimum"):
        store.reserve_domain_slot(
            interval_seconds=MIN_DOMAIN_INTERVAL_SECONDS - 0.001
        )


def test_open_clearance_session_locks_running_run_before_insert():
    run_id = str(uuid.uuid4())
    session_id = str(uuid.uuid4())
    expires_at = datetime(2026, 8, 8, tzinfo=timezone.utc)

    def handler(sql, params):
        if (
            "SELECT status FROM fbref_control.crawl_run" in sql
            and "FOR UPDATE" in sql
        ):
            return [{"status": "running"}], 1
        if "INSERT INTO fbref_control.clearance_session" in sql:
            return [], 1
        if "FROM fbref_control.clearance_session" in sql:
            return [
                {
                    "run_id": run_id,
                    "domain": "fbref.com",
                    "session_version": "persistent-v1",
                    "expires_at": expires_at,
                }
            ], 1
        return [], 0

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    assert store.open_clearance_session(
        domain="fbref.com",
        session_version="persistent-v1",
        expires_at=expires_at,
        run_id=run_id,
        session_id=session_id,
    ) == session_id

    statements = factory.connections[0].fake_cursor.executions
    run_lock_index = next(
        index
        for index, (sql, _params) in enumerate(statements)
        if "SELECT status FROM fbref_control.crawl_run" in sql
    )
    insert_index = next(
        index
        for index, (sql, _params) in enumerate(statements)
        if "INSERT INTO fbref_control.clearance_session" in sql
    )
    assert "FOR UPDATE" in statements[run_lock_index][0]
    assert statements[run_lock_index][1] == (run_id,)
    assert run_lock_index < insert_index


def test_control_uri_prefers_explicit_and_normalizes_airflow_driver():
    assert resolve_control_db_uri(
        {
            "FBREF_CONTROL_DB_URI": "postgres://fbref:pw@db/fbref",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:///ignored.db",
        }
    ) == "postgresql://fbref:pw@db/fbref"
    assert resolve_control_db_uri(
        {
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": (
                "postgresql+psycopg2://airflow:pw@postgres/airflow"
            )
        }
    ) == "postgresql://airflow:pw@postgres/airflow"
    with pytest.raises(ControlStoreConfigError, match="PostgreSQL"):
        ControlStore("sqlite:///airflow.db")


def test_airflow_and_attempt_ids_map_to_stable_uuids():
    first = make_control_run_id("scheduled__2026-07-11", dag_id="fbref")
    second = make_control_run_id("scheduled__2026-07-11", dag_id="fbref")
    assert first == second
    assert uuid.UUID(first).version == 5
    refresh = make_logical_refresh_id(first, "fbref:match:a071faa8")
    reservation = make_budget_reservation_id(refresh)
    assert uuid.UUID(refresh).version == 5
    assert uuid.UUID(reservation).version == 5
    session = str(uuid.uuid4())
    assert make_clearance_tail_reservation_id(session) == (
        make_clearance_tail_reservation_id(session)
    )
    assert uuid.UUID(make_clearance_tail_reservation_id(session)).version == 5


def test_raw_baseline_anchor_is_create_once_and_conflict_checked():
    run_id = str(uuid.uuid4())
    metadata = {}

    def handler(sql, params):
        if (
            "SELECT status, metadata FROM fbref_control.crawl_run" in sql
            and "FOR UPDATE" in sql
        ):
            return [{"status": "running", "metadata": dict(metadata)}], 1
        if "AS source_started" in sql:
            return [{"source_started": False}], 1
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            return [], 1
        if "metadata -> 'raw_baseline'" in sql:
            return [{"raw_baseline": metadata.get("raw_baseline")}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    evidence = {
        "schema_version": "fbref-raw-inventory-v2",
        "raw_root_sha256": "a" * 64,
        "object_count": 2,
        "encoded_bytes": 42,
        "fingerprint_sha256": "b" * 64,
        "baseline_sha256": "c" * 64,
    }

    first = store.record_raw_baseline(run_id, evidence)
    retried = store.record_raw_baseline(run_id, evidence)

    assert first["idempotent"] is False
    assert retried["idempotent"] is True
    assert store.get_raw_baseline(run_id) == evidence
    with pytest.raises(StateConflict, match="different raw baseline"):
        store.record_raw_baseline(
            run_id, {**evidence, "baseline_sha256": "d" * 64}
        )


def test_passed_raw_audit_anchor_is_create_once_and_queryable():
    run_id = str(uuid.uuid4())
    metadata = {"raw_baseline": {"baseline_sha256": "a" * 64}}

    def handler(sql, params):
        if (
            "SELECT status, metadata FROM fbref_control.crawl_run" in sql
            and "FOR UPDATE" in sql
        ):
            return [{"status": "running", "metadata": dict(metadata)}], 1
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            return [], 1
        if "metadata -> 'raw_audit'" in sql:
            return [{"raw_audit": metadata.get("raw_audit")}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    evidence = {
        "schema_version": "fbref-raw-audit-anchor-v1",
        "status": "passed",
        "run_type": "current",
        "audited_control_run_id": run_id,
        "processing_control_run_id": run_id,
        "successful_attempt_count": 2,
        "audited_attempt_count": 2,
        "failure_count": 0,
        "zero_delta_required": False,
        "attempt_snapshot_sha256": "b" * 64,
        "artifact_sha256": "c" * 64,
        "artifact": f"/opt/airflow/logs/fbref_acceptance/{run_id}.json",
    }

    first = store.record_raw_audit(run_id, evidence)
    retried = store.record_raw_audit(run_id, evidence)

    assert first["idempotent"] is False
    assert retried["idempotent"] is True
    assert store.get_raw_audit(run_id) == evidence
    with pytest.raises(StateConflict, match="different raw audit anchor"):
        store.record_raw_audit(
            run_id, {**evidence, "artifact_sha256": "d" * 64}
        )


def test_raw_audit_anchor_rejects_wrong_run_or_missing_baseline():
    run_id = str(uuid.uuid4())
    evidence = {
        "schema_version": "fbref-raw-audit-anchor-v1",
        "status": "passed",
        "run_type": "current",
        "audited_control_run_id": run_id,
        "processing_control_run_id": str(uuid.uuid4()),
        "successful_attempt_count": 1,
        "audited_attempt_count": 1,
        "failure_count": 0,
        "zero_delta_required": False,
        "attempt_snapshot_sha256": "b" * 64,
        "artifact_sha256": "c" * 64,
        "artifact": "/tmp/raw-audit.json",
    }
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(
            lambda sql, params: ([{"status": "running", "metadata": {}}], 1)
        ),
    )

    with pytest.raises(StateConflict, match="does not match"):
        store.record_raw_audit(run_id, evidence)

    evidence["processing_control_run_id"] = run_id
    with pytest.raises(StateConflict, match="without a baseline"):
        store.record_raw_audit(run_id, evidence)


@pytest.mark.parametrize(
    ("status", "source_started", "message"),
    [
        ("succeeded", False, "leaving running state"),
        ("running", True, "fetch processing started"),
    ],
)
def test_first_raw_baseline_cannot_be_anchored_after_source_progress(
    status, source_started, message
):
    run_id = str(uuid.uuid4())

    def handler(sql, _params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": status, "metadata": {}}], 1
        if "AS source_started" in sql:
            return [{"source_started": source_started}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    evidence = {
        "schema_version": "fbref-raw-inventory-v2",
        "raw_root_sha256": "a" * 64,
        "object_count": 0,
        "encoded_bytes": 0,
        "fingerprint_sha256": "b" * 64,
        "baseline_sha256": "c" * 64,
    }

    with pytest.raises(StateConflict, match=message):
        store.record_raw_baseline(run_id, evidence)


def test_raw_attempt_seal_blocks_active_work_and_detects_set_changes():
    run_id = str(uuid.uuid4())
    attempt_ids = [str(uuid.uuid4()), str(uuid.uuid4())]
    metadata = {}
    active = {
        "claimed_attempts": 1,
        "active_leases": 1,
        "active_reservations": 0,
    }

    def handler(sql, params):
        if "SELECT status, metadata" in sql and "FOR UPDATE" in sql:
            return [{"status": "running", "metadata": dict(metadata)}], 1
        if "AS claimed_attempts" in sql:
            return [dict(active)], 1
        if "SELECT attempt_id" in sql and "status = 'succeeded'" in sql:
            return [{"attempt_id": item} for item in attempt_ids], len(
                attempt_ids
            )
        if "SET metadata = metadata ||" in sql:
            metadata.update(json.loads(params[0]))
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with pytest.raises(StateConflict, match="active fetch work"):
        store.seal_raw_fetch_attempts(run_id)

    active.update(
        claimed_attempts=0, active_leases=0, active_reservations=0
    )
    first = store.seal_raw_fetch_attempts(run_id)
    retried = store.seal_raw_fetch_attempts(run_id)
    assert first["successful_attempt_count"] == 2
    assert first["idempotent"] is False
    assert retried["idempotent"] is True

    attempt_ids.append(str(uuid.uuid4()))
    with pytest.raises(StateConflict, match="changed after seal"):
        store.seal_raw_fetch_attempts(run_id)


@pytest.mark.parametrize("status", ["succeeded", "failed", "cancelled"])
def test_raw_attempt_seal_accepts_terminal_replay_source_runs(status):
    run_id = str(uuid.uuid4())

    def handler(sql, params):
        if "SELECT status, metadata" in sql and "FOR UPDATE" in sql:
            return [{"status": status, "metadata": {}}], 1
        if "AS claimed_attempts" in sql:
            return [
                {
                    "claimed_attempts": 0,
                    "active_leases": 0,
                    "active_reservations": 0,
                }
            ], 1
        if "SELECT attempt_id" in sql and "status = 'succeeded'" in sql:
            return [], 0
        if "SET metadata = metadata ||" in sql:
            assert json.loads(params[0])["raw_fetch_attempt_snapshot"][
                "successful_attempt_count"
            ] == 0
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert store.seal_raw_fetch_attempts(run_id)[
        "successful_attempt_count"
    ] == 0


def test_claim_returns_no_work_after_raw_attempt_snapshot_is_sealed():
    run_id = str(uuid.uuid4())
    executions = []

    def handler(sql, _params):
        executions.append(sql)
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [
                {
                    "status": "running",
                    "metadata": {
                        "raw_fetch_attempt_snapshot": {
                            "schema_version": (
                                "fbref-raw-attempt-snapshot-v1"
                            )
                        }
                    },
                }
            ], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert store.claim_targets(run_id, "late-worker") == []
    assert len(executions) == 1


def test_migrations_are_advisory_locked_versioned_and_idempotent():
    installed = {}

    def handler(sql, params):
        if "SELECT version, name, checksum" in sql:
            return list(installed.values()), len(installed)
        if "INSERT INTO fbref_control.schema_migration" in sql:
            version, name, checksum = params
            installed[version] = {
                "version": version,
                "name": name,
                "checksum": checksum,
            }
            return [], 1
        return [], 0

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )
    assert store.migrate() == tuple(migration.version for migration in MIGRATIONS)
    assert store.migrate() == ()
    statements = [
        sql
        for connection in factory.connections
        for sql, _ in connection.fake_cursor.executions
    ]
    assert any("pg_advisory_xact_lock" in sql for sql in statements)
    assert all(connection.committed for connection in factory.connections)
    assert len(installed) == len(MIGRATIONS)


def test_migration_validation_is_exact_and_read_only():
    installed = {
        migration.version: {
            "version": migration.version,
            "name": migration.name,
            "checksum": migration.checksum,
        }
        for migration in MIGRATIONS
    }

    def handler(sql, _params):
        if "SELECT version, name, checksum" in sql:
            return list(installed.values()), len(installed)
        return [], 0

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    assert store.validate_migrations() == {
        "status": "passed",
        "versions": [migration.version for migration in MIGRATIONS],
        "checksum_verified": True,
        "read_only": True,
    }
    statements = factory.connections[0].fake_cursor.executions
    assert statements[0] == ("SET TRANSACTION READ ONLY", None)
    assert all(
        not sql.startswith(("CREATE ", "ALTER ", "INSERT ", "UPDATE "))
        for sql, _ in statements
    )


def test_migration_validation_rejects_missing_or_changed_history():
    rows = [
        {
            "version": migration.version,
            "name": migration.name,
            "checksum": migration.checksum,
        }
        for migration in MIGRATIONS
    ]

    def store_for(selected):
        def handler(sql, _params):
            if "SELECT version, name, checksum" in sql:
                return list(selected), len(selected)
            return [], 0

        return ControlStore(
            "postgresql://airflow:pw@postgres/airflow",
            connection_factory=FakeFactory(handler),
        )

    with pytest.raises(MigrationError, match="missing"):
        store_for(rows[:-1]).validate_migrations()

    changed = [dict(row) for row in rows]
    changed[-1]["checksum"] = "0" * 64
    with pytest.raises(MigrationError, match="checksum mismatch"):
        store_for(changed).validate_migrations()


def test_schema_contains_all_control_entities_and_fencing_constraints():
    ddl = "\n".join(
        statement
        for migration in MIGRATIONS
        for statement in migration.statements
    ).lower()
    for table in (
        "crawl_run",
        "budget_reservation",
        "registry_snapshot",
        "competition_registry",
        "season_registry",
        "page_frontier",
        "run_target",
        "fetch_attempt",
        "dataset_manifest",
        "observation_processing",
        "clearance_session",
        "domain_throttle",
    ):
        assert f"fbref_control.{table}" in ddl
    assert "canonical_url text not null unique" in ddl
    assert "claim_token uuid" in ddl
    assert "lease_epoch" in ddl
    assert "provider_billed_bytes bigint" in ddl
    assert "http_request_count bigint" in ddl
    assert "http_status_history integer[]" in ddl
    assert "browser_bootstrap_attempts bigint" in ddl
    assert "browser_unobserved_bytes bigint" in ddl
    assert "stateful_parser_version text" in ddl
    assert "unique (run_id, logical_refresh_id)" not in ddl
    claim_source = inspect.getsource(ControlStore.claim_targets)
    assert "SKIP LOCKED" in claim_source
    assert "claim_token" in claim_source


def test_backfill_registry_selection_is_bounded_and_skips_completed_once():
    source = inspect.getsource(ControlStore.list_backfill_seasons)
    assert "LEFT JOIN fbref_control.page_frontier" in source
    assert "historical_once" in source
    assert "frontier.state = 'fetched'" in source
    assert "frontier.next_fetch_at IS NULL" in source
    assert "direct_match_only" in source
    assert "last_error_class = 'ScopeQuarantined'" in source
    assert "last_error_message = 'noncurrent_season'" in source
    assert "season.season_id FROM '([0-9]{4})$'" in source
    assert "DESC NULLS LAST" in source
    assert "LIMIT %s" in source

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(lambda *_: ([], 0)),
    )
    with pytest.raises(ValueError, match="between 1 and 25"):
        store.list_backfill_seasons(limit=26)


def test_budget_is_atomic_per_attempt_and_allows_retry_of_logical_refresh():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    attempts = [str(uuid.uuid4()), str(uuid.uuid4())]
    run = {
        "run_id": run_id,
        "status": "running",
        "request_limit": 2,
        "byte_limit": 200,
        "requests_reserved": 0,
        "bytes_reserved": 0,
        "requests_used": 0,
        "bytes_used": 0,
    }
    reservations = {}
    lock_events = []

    def handler(sql, params):
        if "FROM fbref_control.crawl_run" in sql and "FOR UPDATE" in sql:
            lock_events.append("run")
            return [dict(run)], 1
        if (
            "FROM fbref_control.budget_reservation" in sql
            and "reservation_id = %s" in sql
        ):
            if "FOR UPDATE" in sql:
                lock_events.append("reservation")
            row = reservations.get(params[0])
            return ([] if row is None else [dict(row)]), int(row is not None)
        if "INSERT INTO fbref_control.budget_reservation" in sql:
            reservation_id, selected_run, refresh, requests, bytes_ = params
            row = {
                "reservation_id": reservation_id,
                "run_id": selected_run,
                "logical_refresh_id": refresh,
                "requests_reserved": requests,
                "bytes_reserved": bytes_,
                "requests_used": None,
                "bytes_used": None,
                "status": "reserved",
            }
            reservations[reservation_id] = row
            return [dict(row)], 1
        if "SET requests_reserved = requests_reserved +" in sql:
            requests, bytes_, _ = params
            run["requests_reserved"] += requests
            run["bytes_reserved"] += bytes_
            return [], 1
        if "SET status = 'settled'" in sql:
            used_requests, used_bytes, reservation_id = params
            row = reservations[reservation_id]
            row.update(
                status="settled",
                requests_used=used_requests,
                bytes_used=used_bytes,
            )
            return [dict(row)], 1
        if "SET requests_reserved = requests_reserved -" in sql:
            reserved_requests, reserved_bytes, used_requests, used_bytes, *_ = params
            run["requests_reserved"] -= reserved_requests
            run["bytes_reserved"] -= reserved_bytes
            run["requests_used"] += used_requests
            run["bytes_used"] += used_bytes
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    first = store.reserve_budget(
        run_id,
        refresh_id,
        bytes_=100,
        attempt_id=attempts[0],
    )
    lock_events.clear()
    store.settle_budget(first.reservation_id, requests_used=1, bytes_used=80)
    assert lock_events == ["run", "reservation"]
    second = store.reserve_budget(
        run_id,
        refresh_id,
        bytes_=100,
        attempt_id=attempts[1],
    )
    duplicate = store.reserve_budget(
        run_id,
        refresh_id,
        bytes_=100,
        attempt_id=attempts[1],
    )

    assert first.reservation_id != second.reservation_id
    assert duplicate == second
    assert run["requests_used"] == 1
    assert run["requests_reserved"] == 1
    with pytest.raises(BudgetExceeded):
        store.reserve_budget(
            run_id,
            refresh_id,
            bytes_=1,
            attempt_id=str(uuid.uuid4()),
        )


def test_claim_is_bounded_and_returns_uuid_fence():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    expiry = datetime(2026, 7, 11, 12, tzinfo=timezone.utc)

    def handler(sql, _params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            assert "FOR UPDATE" in sql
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
            return [
                {
                    "target_id": "fbref:match:a071faa8",
                    "logical_refresh_id": refresh_id,
                    "canonical_url": "https://fbref.com/en/matches/a071faa8",
                    "page_kind": "match",
                    "source_ids": {"match_id": "a071faa8"},
                    "lease_epoch": 4,
                }
            ], 1
        if "RETURNING lease_expires_at" in sql:
            return [{"lease_expires_at": expiry}], 1
        if "UPDATE fbref_control.run_target" in sql:
            return [], 1
        if "COALESCE(max(attempt_number)" in sql:
            return [{"number": 2}], 1
        if "INSERT INTO fbref_control.fetch_attempt" in sql:
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    lease = store.claim_targets(run_id, "worker-1", limit=1)[0]
    assert lease.target_id == "fbref:match:a071faa8"
    assert lease.lease_epoch == 5
    assert lease.attempt_number == 2
    assert uuid.UUID(lease.claim_token).version == 4
    assert lease.lease_expires_at == expiry
    with pytest.raises(ValueError, match="between 1 and 25"):
        store.claim_targets(run_id, "worker-1", limit=26)


def test_publication_policy_distinguishes_required_from_discovered_standings():
    assert PUBLICATION_REQUIRED_PAGE_KINDS == (
        "competition_index",
        "competition",
        "season",
        "season_stats",
        "schedule",
        "match",
    )
    assert PUBLICATION_FRESHNESS_PAGE_KINDS == frozenset(
        (*PUBLICATION_REQUIRED_PAGE_KINDS, "standings", "squad")
    )
    assert set(DISCOVERY_SPINE_PAGE_KINDS).isdisjoint(
        OTHER_PUBLICATION_CRITICAL_PAGE_KINDS
    )


def test_due_cohort_uses_explicit_publication_admission_tiers():
    selected = {}

    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            selected["run_sql"] = sql
            return [{"status": "running"}], 1
        if "SELECT frontier.target_id" in sql:
            selected["sql"] = sql
            selected["params"] = params
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    run_id = str(uuid.uuid4())
    assert store.create_due_run_cohort(run_id, limit=5) == []
    assert "FOR UPDATE" in selected["run_sql"]
    sql = selected["sql"]
    ordering = sql[sql.rindex("ORDER BY eligible.admission_tier") :]
    assert ordering.index("eligible.admission_tier") < ordering.index(
        "eligible.due_at"
    ) < ordering.index("frontier.priority DESC")
    assert "last_fetched_at IS NOT NULL" not in sql[
        sql.index("CASE") : sql.index("END AS admission_tier")
    ]
    assert "frontier.page_kind = 'competition_index' THEN 0" in sql
    assert "frontier.page_kind = 'match'" in sql
    assert "COALESCE(scope.has_current_season, false) THEN 2" in sql
    assert "frontier.refresh_policy <> 'historical_once'" in sql
    # The candidate CTE owns the first four parameters (#1319); the
    # admission-tier arrays moved behind them.
    assert selected["params"][:4] == (None, None, None, None)
    assert selected["params"][4:7] == (
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        list(OTHER_PUBLICATION_CRITICAL_PAGE_KINDS),
    )
    assert selected["params"][-2:] == (run_id, 5)
    assert "fbref_control.frontier_provenance" in sql
    assert "scope.scope_count > 0" in sql
    assert "scope.has_female" in sql
    assert "scope.has_unknown" in sql
    assert "scope.has_current_season" in sql
    assert "NOT (frontier.source_ids ? 'competition_id')" not in sql
    assert "FOR UPDATE OF frontier SKIP LOCKED" in sql


def test_due_cohort_promotes_spine_starved_past_its_freshness_sla():
    selected = {}

    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "SELECT frontier.target_id" in sql:
            selected["sql"] = sql
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert store.create_due_run_cohort(str(uuid.uuid4()), limit=5) == []
    sql = selected["sql"]
    case = sql[sql.index("CASE") : sql.index("END AS admission_tier")]
    # A spine page overdue by more than a whole freshness SLA outranks the
    # match drain, otherwise a permanent match backlog starves discovery.
    assert case.index("sla.sla_seconds") < case.index(
        "frontier.page_kind = 'match'"
    )
    assert (
        "frontier.page_kind = ANY(%s::text[]) "
        "AND frontier.refresh_policy <> 'historical_once' "
        "AND COALESCE( frontier.retry_after, frontier.next_fetch_at, "
        "frontier.last_fetched_at, frontier.created_at ) "
        "< clock_timestamp() - (sla.sla_seconds * interval '1 second') THEN 1"
    ) in case
    # The escape reuses the publication freshness SLA, not a private constant.
    assert "sla(page_kind, sla_seconds) AS ( VALUES" in sql
    assert "('schedule', 86400)" in sql
    # Page kinds without an SLA row must keep their eligibility.
    assert "LEFT JOIN sla ON sla.page_kind = frontier.page_kind" in sql


def test_due_cohort_rechecks_cross_run_membership_after_frontier_lock():
    run_id = str(uuid.uuid4())
    already_owned = "fbref:match:already-owned"
    accepted = "fbref:match:accepted"
    inserted = []

    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "SELECT frontier.target_id" in sql:
            return [
                {"target_id": already_owned},
                {"target_id": accepted},
            ], 2
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 5}], 1
        if "SELECT outstanding.run_id" in sql:
            if params == (already_owned,):
                return [{"run_id": str(uuid.uuid4())}], 1
            return [], 0
        if "INSERT INTO fbref_control.run_target" in sql:
            inserted.append(params)
            return [], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    cohort = store.create_due_run_cohort(run_id, limit=2)

    assert [item.target_id for item in cohort] == [accepted]
    assert cohort[0].ordinal == 5
    assert inserted == [
        (
            run_id,
            accepted,
            make_logical_refresh_id(run_id, accepted),
            5,
        )
    ]


def test_claim_rechecks_registry_scope_before_any_network_lease():
    source = inspect.getsource(ControlStore.claim_targets)

    assert "_frontier_scope_cte_for_candidates(" in source
    assert "scope.scope_count > 0" in source
    assert "scope.competition_missing" in source
    assert "scope.has_female" in source
    assert "scope.has_unknown" in source
    assert "scope.has_current_season" in source
    assert "frontier.refresh_policy = 'historical_once'" in source
    assert "NOT (frontier.source_ids ? 'competition_id')" not in source


def test_claim_scope_cte_filters_a_new_queued_target_without_valid_scope():
    """Deferring repair cannot lease a newly queued unresolved target."""

    source = inspect.getsource(ControlStore.claim_targets)

    assert "frontier.state IN ('queued', 'retry')" in source
    assert "LEFT JOIN scope_rollup AS scope" in source
    assert "scope.scope_count > 0" in source
    assert "NOT COALESCE(scope.competition_missing, true)" in source
    assert "NOT COALESCE(scope.has_unknown, true)" in source
    assert "NOT COALESCE(scope.has_female, false)" in source
    assert "NOT COALESCE(scope.inactive_competition, true)" in source
    assert "NOT COALESCE(scope.invalid_season, true)" in source


def test_candidate_scope_cte_is_the_shared_rollup_plus_candidate_joins():
    """The narrowed CTE is the shared rollup plus exactly three insertions."""

    candidate_sql = "        SELECT probe.target_id FROM probe AS probe"
    narrowed = _frontier_scope_cte_for_candidates(candidate_sql)

    stripped = narrowed.replace(
        "WITH scope_candidates AS MATERIALIZED (\n"
        f"{candidate_sql}\n"
        "    ),\n    ",
        "WITH ",
        1,
    )
    for join in (
        "\n        JOIN scope_candidates AS candidate"
        "\n          ON candidate.target_id = frontier.target_id",
        "\n        JOIN scope_candidates AS candidate"
        "\n          ON candidate.target_id = edge.child_target_id",
    ):
        assert stripped.count(join) == 1
        stripped = stripped.replace(join, "", 1)

    assert stripped == _FRONTIER_SCOPE_CTE
    with pytest.raises(ValueError, match="format placeholders"):
        _frontier_scope_cte_for_candidates("SELECT {oops}")


def _claim_sql_probe(run_id, seen):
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
        if (
            "UPDATE fbref_control.page_frontier" in sql
            and "lease_expires_at <=" in sql
        ):
            return [], 0
        if "SELECT target.target_id" in sql:
            seen["sql"] = sql
            seen["params"] = _params
            return [], 0
        raise AssertionError(sql)

    return handler


def test_claim_scope_is_narrowed_to_this_runs_targets():
    run_id = str(uuid.uuid4())
    seen = {}
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(_claim_sql_probe(run_id, seen)),
    )

    assert (
        store.claim_targets(
            run_id,
            "worker-1",
            limit=5,
            page_kinds=("match",),
            refresh_policies=("daily",),
        )
        == []
    )

    sql = seen["sql"]
    assert sql.lstrip().startswith("WITH scope_candidates AS MATERIALIZED")
    assert "FROM fbref_control.run_target AS candidate_target" in sql
    assert "JOIN scope_candidates AS claim_candidate" in sql
    assert "ON candidate.target_id = edge.child_target_id" in sql
    # The candidate predicate is the outer predicate, verbatim.
    assert sql.count("status IN ('pending', 'retry')") == 3
    assert seen["params"] == (
        run_id,
        run_id,
        ["match"],
        ["match"],
        ["daily"],
        ["daily"],
        5,
    )


def test_due_cohort_scope_is_narrowed_to_due_candidates():
    run_id = str(uuid.uuid4())
    seen = {}

    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "SELECT frontier.target_id" in sql:
            seen["sql"] = sql
            seen["params"] = params
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert (
        store.create_due_run_cohort(
            run_id,
            page_kinds=("match",),
            refresh_policies=("daily",),
            limit=5,
        )
        == []
    )

    sql = seen["sql"]
    assert sql.lstrip().startswith("WITH scope_candidates AS MATERIALIZED")
    assert "FROM fbref_control.page_frontier AS candidate_frontier" in sql
    assert "JOIN scope_candidates AS cohort_candidate" in sql
    # Every non-scope predicate of ``eligible`` is repeated verbatim in the
    # candidate CTE, so the candidate set stays a superset of ``eligible``.
    for predicate in (
        "state IN ('queued', 'retry')",
        "state = 'fetched'",
        "next_fetch_at IS NOT NULL",
        "retry_after IS NULL",
        "refresh_policy = ANY(%s::text[])",
    ):
        assert sql.count(predicate) == 2, predicate
    assert sql.count("%s::text[] IS NULL") == 4
    assert seen["params"] == (
        ["match"],
        ["match"],
        ["daily"],
        ["daily"],
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        list(OTHER_PUBLICATION_CRITICAL_PAGE_KINDS),
        ["match"],
        ["match"],
        ["daily"],
        ["daily"],
        run_id,
        run_id,
        run_id,
        5,
    )


def _due_cohort_handler(run_row, seen, aliases=()):
    """Answer the run fence, the alias lookup and an empty due cohort."""

    def handler(sql, params):
        if sql.startswith("SELECT status, metadata FROM fbref_control.crawl_run"):
            return [run_row], 1
        if "FROM fbref_control.season_alias" in sql:
            seen["alias_sql"] = sql
            seen["alias_params"] = params
            return [
                {"competition_id": competition_id, "alias": alias}
                for competition_id, alias in aliases
            ], len(aliases)
        if "SELECT frontier.target_id" in sql:
            seen["sql"] = sql
            seen["params"] = params
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        raise AssertionError(sql)

    return handler


def _scope_candidates(sql):
    """Return the ``scope_candidates`` CTE of a captured admission statement."""
    return sql[: sql.index("declared_scope AS (")]


_CAMPAIGN_RUN_ROW = {
    "status": "running",
    "metadata": {
        "history_campaign": "adult-men-2026-v1",
        "history_seasons": [{"competition_id": "25", "season_id": "2026"}],
    },
}


def test_history_campaign_due_cohort_pins_scope_candidates_to_the_pinned_season():
    run_id = str(uuid.uuid4())
    campaign = {}
    ordinary = {}

    def admit(run_row, seen):
        store = ControlStore(
            "postgresql://airflow:pw@postgres/airflow",
            connection_factory=FakeFactory(
                _due_cohort_handler(run_row, seen, aliases=[("25", "2025-2026")])
            ),
        )
        assert (
            store.create_due_run_cohort(
                run_id,
                page_kinds=("match",),
                refresh_policies=("historical_once",),
                limit=5,
            )
            == []
        )

    admit(_CAMPAIGN_RUN_ROW, campaign)
    admit({"status": "running", "metadata": {}}, ordinary)

    # The pinned canonical season is widened by its aliases once, instead of
    # evaluating the per-row history_seasons fence over every due page.
    assert campaign["alias_sql"] == (
        "SELECT competition_id, alias FROM fbref_control.season_alias "
        "WHERE source = 'fbref' AND (competition_id, season_id) IN "
        "(SELECT * FROM unnest(%s::text[], %s::text[]))"
    )
    assert campaign["alias_params"] == (["25"], ["2026"])
    assert "alias_sql" not in ordinary

    sql = campaign["sql"]
    pinned = _scope_candidates(sql)
    assert pinned[: pinned.index("WHERE (")] == (
        "WITH scope_candidates AS MATERIALIZED ( "
        "SELECT DISTINCT candidate_frontier.target_id FROM ( "
        "SELECT f.target_id FROM fbref_control.page_frontier AS f "
        "JOIN unnest(%s::text[], %s::text[]) AS pin(competition_id, season_key) "
        "ON f.source = 'fbref' "
        "AND f.source_ids ->> 'competition_id' = pin.competition_id "
        "AND f.source_ids ->> 'season_id' = pin.season_key UNION "
        "SELECT e.child_target_id AS target_id "
        "FROM fbref_control.frontier_provenance AS e "
        "JOIN unnest(%s::text[], %s::text[]) AS pin(competition_id, season_key) "
        "ON e.carried_competition_id = pin.competition_id "
        "AND e.carried_season_id = pin.season_key ) AS pinned_targets "
        "JOIN fbref_control.page_frontier AS candidate_frontier "
        "ON candidate_frontier.target_id = pinned_targets.target_id "
    )
    # The frontier and the provenance lookups each take the canonical season
    # id together with every alias of it, as positional key pairs.
    keys = (["25", "25"], ["2025-2026", "2026"])
    filters = (["match"], ["match"], ["historical_once"], ["historical_once"])
    assert campaign["params"][:4] == (*keys, *keys)
    # The due predicates and the whole statement behind the candidate CTE are
    # the ordinary admission verbatim: membership is still decided by the same
    # fence, only over the pinned candidates.
    unpinned = _scope_candidates(ordinary["sql"])
    assert pinned[pinned.index("WHERE (") :] == unpinned[unpinned.index("WHERE (") :]
    assert sql[len(pinned) :] == ordinary["sql"][len(unpinned) :]
    assert campaign["params"][4:8] == filters == ordinary["params"][:4]
    assert campaign["params"][8:] == ordinary["params"][4:]
    assert "JOIN scope_candidates AS cohort_candidate" in sql
    assert "jsonb_array_elements(campaign_run.metadata->'history_seasons')" in sql
    assert "FOR UPDATE OF frontier SKIP LOCKED" in sql


@pytest.mark.parametrize("metadata", [
    {"history_campaign": "adult-men-2026-v1", "history_seasons": []},
    {"history_campaign": "adult-men-2026-v1"},
    {
        "history_campaign": "adult-men-2026-v1",
        "history_seasons": [{"competition_id": "25"}, {"season_id": "2026"}, "25/2026"],
    },
])
def test_history_campaign_due_cohort_without_pinned_seasons_admits_nothing(metadata):
    factory = FakeFactory(
        _due_cohort_handler({"status": "running", "metadata": metadata}, {})
    )

    cohort = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    ).create_due_run_cohort(str(uuid.uuid4()), limit=5)

    # No page can satisfy the history_seasons fence without a pinned season,
    # so neither the alias lookup nor the admission statement is issued.
    assert cohort == []
    assert [sql for sql, _ in factory.connections[0].fake_cursor.executions] == [
        "SELECT status, metadata FROM fbref_control.crawl_run "
        "WHERE run_id = %s FOR UPDATE"
    ]


@pytest.mark.parametrize("run_row", [
    {"status": "running"},
    {"status": "running", "metadata": None},
    {"status": "running", "metadata": {}},
    {
        "status": "running",
        "metadata": {"history_seasons": [{"competition_id": "25", "season_id": "2026"}]},
    },
])
def test_ordinary_due_cohort_keeps_the_unpinned_scope_candidates(run_row):
    run_id = str(uuid.uuid4())
    seen = {}

    assert (
        ControlStore(
            "postgresql://airflow:pw@postgres/airflow",
            connection_factory=FakeFactory(_due_cohort_handler(run_row, seen)),
        ).create_due_run_cohort(run_id, limit=5)
        == []
    )

    # Only a history campaign is pinned: an ordinary run still scopes every
    # due page and issues no season lookup.
    assert "alias_sql" not in seen
    assert "pinned_targets" not in seen["sql"]
    assert _scope_candidates(seen["sql"]) == (
        "WITH scope_candidates AS MATERIALIZED ( "
        "SELECT candidate_frontier.target_id "
        "FROM fbref_control.page_frontier AS candidate_frontier WHERE ( "
        "candidate_frontier.state IN ('queued', 'retry') OR ( "
        "candidate_frontier.state = 'fetched' "
        "AND candidate_frontier.next_fetch_at IS NOT NULL "
        "AND candidate_frontier.next_fetch_at <= clock_timestamp() ) ) "
        "AND (candidate_frontier.next_fetch_at IS NULL "
        "OR candidate_frontier.next_fetch_at <= clock_timestamp()) "
        "AND (candidate_frontier.retry_after IS NULL "
        "OR candidate_frontier.retry_after <= clock_timestamp()) "
        "AND (%s::text[] IS NULL OR candidate_frontier.page_kind = ANY(%s::text[])) "
        "AND (%s::text[] IS NULL OR candidate_frontier.refresh_policy = ANY(%s::text[])) ), "
    )
    assert seen["params"] == (
        None,
        None,
        None,
        None,
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
        list(OTHER_PUBLICATION_CRITICAL_PAGE_KINDS),
        None,
        None,
        None,
        None,
        run_id,
        run_id,
        run_id,
        5,
    )


def test_no_frontier_scope_cte_scans_the_whole_provenance_on_the_claim_path():
    """Neither batch operator may walk provenance without a candidate fence."""

    claim_seen = {}
    ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(_claim_sql_probe("", claim_seen)),
    ).claim_targets(str(uuid.uuid4()), "worker-1", limit=5)

    cohort_seen = {}

    def cohort_handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "SELECT frontier.target_id" in sql:
            cohort_seen["sql"] = sql
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        raise AssertionError(sql)

    ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(cohort_handler),
    ).create_due_run_cohort(str(uuid.uuid4()), limit=5)

    for sql in (claim_seen["sql"], cohort_seen["sql"]):
        assert sql.count("FROM fbref_control.frontier_provenance AS edge") == 1
        branch = sql[
            sql.index("FROM fbref_control.frontier_provenance AS edge") : sql.index(
                "WHERE edge.carried_competition_id IS NOT NULL"
            )
        ]
        assert "JOIN scope_candidates AS candidate" in branch
        assert "ON candidate.target_id = edge.child_target_id" in branch


def test_run_target_counts_uses_one_grouped_statement():
    statements = []

    def handler(sql, params):
        statements.append((sql, params))
        return (
            [
                {"status": "pending", "count": 4},
                {"status": "succeeded", "count": 21},
            ],
            2,
        )

    run_id = str(uuid.uuid4())
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert store.get_run_target_counts(run_id) == {
        "pending": 4,
        "succeeded": 21,
    }
    assert len(statements) == 1
    sql, params = statements[0]
    assert "FROM fbref_control.run_target" in sql
    assert "GROUP BY status" in sql
    assert "scope_rollup" not in sql
    assert "frontier_provenance" not in sql
    assert params == (run_id,)


def test_explicit_cohort_cannot_steal_target_from_active_run_or_canary():
    first_run = str(uuid.uuid4())
    canary_run = str(uuid.uuid4())
    target_id = "fbref:competition_index:all"
    memberships = {}

    def handler(sql, params):
        if "SELECT status FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "SELECT state FROM fbref_control.page_frontier" in sql:
            return [{"state": "queued"}], 1
        if "SELECT logical_refresh_id, ordinal" in sql:
            row = memberships.get((params[0], params[1]))
            return ([] if row is None else [dict(row)]), int(row is not None)
        if "SELECT outstanding.run_id" in sql:
            rows = [
                {"run_id": run_id}
                for (run_id, installed_target), _ in memberships.items()
                if installed_target == params[0] and run_id != params[1]
            ]
            return rows[:1], int(bool(rows))
        if "INSERT INTO fbref_control.run_target" in sql:
            run_id, installed_target, refresh, ordinal = params
            memberships[(run_id, installed_target)] = {
                "logical_refresh_id": refresh,
                "ordinal": ordinal,
            }
            return [], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    first = CohortTarget(target_id, str(uuid.uuid4()), 0)
    canary = CohortTarget(target_id, str(uuid.uuid4()), 0)

    assert store.create_run_cohort(first_run, [first]) == 1
    assert store.create_run_cohort(first_run, [first]) == 0
    with pytest.raises(StateConflict, match="already belongs to active run"):
        store.create_run_cohort(canary_run, [canary])

    assert list(memberships) == [(first_run, target_id)]


def test_acceptance_explicit_cohort_freezes_exact_order_idempotently():
    run_id = str(uuid.uuid4())
    target_ids = ["fbref:competition_index:all", "fbref:competition:9"]
    memberships = []
    executions = []

    def handler(sql, params):
        executions.append((sql, params))
        if "SELECT status, run_type, request_limit" in sql:
            return [{
                "status": "running",
                "run_type": "current",
                "request_limit": 100,
                "byte_limit": 50 * 1024 * 1024,
                "metadata": {
                    "acceptance_scope": "current",
                    "acceptance_profile": True,
                    "publication_eligible": False,
                    "shard_size": 25,
                },
            }], 1
        if (
            "SELECT target_id, logical_refresh_id, ordinal" in sql
            and "WHERE run_id" in sql
        ):
            return [dict(item) for item in memberships], len(memberships)
        if "requested(target_id, ordinal)" in sql:
            return [{"target_id": item} for item in params[0]], len(params[0])
        if "SELECT outstanding.target_id" in sql:
            return [], 0
        if "INSERT INTO fbref_control.run_target" in sql:
            memberships.append({
                "target_id": params[1],
                "logical_refresh_id": params[2],
                "ordinal": params[3],
            })
            return [], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    first = store.create_explicit_run_cohort(run_id, target_ids)
    repeated = store.create_explicit_run_cohort(run_id, target_ids)

    assert repeated == first
    assert [item.target_id for item in first] == target_ids
    assert [item.ordinal for item in first] == [0, 1]
    assert all(uuid.UUID(item.logical_refresh_id).version == 5 for item in first)
    with pytest.raises(StateConflict, match="different immutable cohort"):
        store.create_explicit_run_cohort(run_id, list(reversed(target_ids)))
    selection_sql = next(
        sql for sql, _ in executions if "requested(target_id, ordinal)" in sql
    )
    assert "scope.has_unknown" in selection_sql
    assert "frontier.refresh_policy <> 'historical_once'" in selection_sql


def test_acceptance_candidate_list_is_slot_bounded_and_fail_closed():
    executions = []

    def handler(sql, params):
        executions.append((sql, params))
        return [{
            "target_id": "fbref:player:deadbeef",
            "page_kind": "player",
            "canonical_url": "https://fbref.com/en/players/deadbeef/example",
            "source_ids": {"player_id": "deadbeef"},
            "refresh_policy": "weekly",
            "state": "fetched",
            "gender": "male",
            "competition_id": "9",
            "season_id": "2025-2026",
            "is_current": True,
            "evidence_class": "empty_player",
        }], 1

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    rows = store.list_acceptance_candidates(scope="current", limit=1000)

    assert rows[0]["source_ids"] == {"player_id": "deadbeef"}
    assert rows[0]["evidence_class"] == "empty_player"
    sql, params = executions[0]
    assert "coverage_rank <= 10" in sql
    assert "NULLIF(trim(manifest.error_message), '')" in sql
    assert "manifest.availability NOT IN ('unknown', 'error')" in sql
    assert params[-1] == 1000
    with pytest.raises(ValueError, match="current or history"):
        store.list_acceptance_candidates(scope="all")


def test_recurring_frontier_policy_dominates_one_shot_and_requeues_upgrade():
    source = inspect.getsource(ControlStore.upsert_frontier_target)

    assert "refresh_policy NOT IN" in source
    assert "'historical_once', 'current_completed_once'" in source
    assert "THEN fbref_control.page_frontier.refresh_policy" in source
    assert "page_kind = 'match'" in source
    assert "EXCLUDED.refresh_policy = 'current_completed_once'" in source
    assert "page_kind = 'season'" in source
    assert "EXCLUDED.refresh_policy = 'historical_once'" in source
    assert "THEN clock_timestamp()" in source


def test_upsert_supersedes_quarantined_canonical_url_squatter():
    # A skipped or quarantined, mis-classified target holding a canonical URL
    # must not
    # permanently block the correctly classified target from claiming it
    # (the #949 /stats/ player-standard mis-mint).  The URL is released onto a
    # dead sentinel; append-only provenance is never deleted.
    source = inspect.getsource(ControlStore.upsert_frontier_target)

    assert 'str(row["state"]) in {"skipped", "quarantined"}' in source
    assert "#superseded:" in source
    assert "UPDATE fbref_control.page_frontier" in source
    # Active leases and all other states must still fail closed.
    assert 'if row["state"] == "leased":' in source
    assert "Cannot change target identity under an active lease" in source
    assert "Canonical URL already belongs to" in source


def test_registry_transitions_close_out_of_scope_frontier_without_deletion():
    competition_source = inspect.getsource(ControlStore.reconcile_competitions)
    season_source = inspect.getsource(ControlStore.reconcile_seasons)
    summary_source = inspect.getsource(ControlStore.get_run_summary)

    assert "frontier_scope_closed" in competition_source
    assert "THEN 'quarantined'" in competition_source
    assert "frontier.last_error_class = 'ScopeQuarantined'" in competition_source
    assert "ELSE 'skipped'" in competition_source
    assert "frontier.state <> 'leased'" in competition_source
    assert "frontier_scope_closed" in season_source
    assert "NOT season.is_current" in season_source
    assert "frontier.refresh_policy <> 'historical_once'" in season_source
    assert "frontier.state NOT IN" in summary_source
    assert "'skipped', 'quarantined', 'dead'" in summary_source


def test_registry_snapshot_rejects_metadata_change_for_same_identity():
    snapshot_id = str(uuid.uuid4())
    run_id = str(uuid.uuid4())
    fetched_at = datetime(2026, 7, 11, 12, tzinfo=timezone.utc)

    def handler(sql, _params):
        if "INSERT INTO fbref_control.registry_snapshot" in sql:
            return [], 0
        if "FROM fbref_control.registry_snapshot" in sql:
            return [{
                "run_id": run_id,
                "source": "fbref",
                "content_hash": "abc123",
                "successful": True,
                "fetched_at": fetched_at,
                "metadata": {"page_kind": "competition"},
            }], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with pytest.raises(StateConflict, match="different evidence"):
        store.create_registry_snapshot(
            snapshot_id=snapshot_id,
            run_id=run_id,
            fetched_at=fetched_at,
            successful=True,
            content_hash="abc123",
            metadata={"page_kind": "competition_index"},
        )


def test_pipeline_candidates_require_per_observation_completion_fence():
    captured = {}

    def handler(sql, params):
        if "SELECT DISTINCT ON (target.ordinal)" in sql:
            captured["sql"] = sql
            captured["params"] = params
            return [], 0
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    store.list_replay_fetches(
        str(uuid.uuid4()),
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="discovery-v1",
        page_kinds=["schedule"],
    )

    assert "fbref_control.observation_processing" in captured["sql"]
    assert "observed.logical_refresh_id" in captured["sql"]
    assert "observed.status = 'succeeded'" in captured["sql"]
    assert "typed:__complete__" not in captured["sql"]
    assert captured["params"].count("typed-v3") == 3
    assert "discovery-v1" in captured["params"]


def test_parser_only_remediation_keeps_content_manifest_completion_key():
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [], 0

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    store.list_replay_fetches(
        str(uuid.uuid4()),
        parser_version="remediation-v1",
        page_kinds=["match"],
    )

    assert "fbref_control.dataset_manifest" in captured["sql"]
    assert "manifest.dataset = '__page__'" in captured["sql"]


def test_latest_content_guard_holds_a_non_key_update_frontier_lock():
    refresh_id = str(uuid.uuid4())
    captured = []

    def handler(sql, params):
        captured.append((sql, params))
        if "FROM fbref_control.page_frontier" in sql:
            return [{"state": "fetched", "last_content_hash": "hash-1"}], 1
        if "FROM fbref_control.fetch_attempt" in sql:
            return [
                {
                    "logical_refresh_id": refresh_id,
                    "content_hash": "hash-1",
                }
            ], 1
        raise AssertionError(sql)

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    with store.guard_latest_content(
        "fbref:match:a071faa8", "hash-1", refresh_id
    ) as latest:
        assert latest is True
        assert factory.connections[0].committed is False

    assert any("FOR NO KEY UPDATE" in sql for sql, _ in captured)
    latest_sql = next(
        sql
        for sql, _ in captured
        if "FROM fbref_control.fetch_attempt" in sql
    )
    assert "ORDER BY lease_epoch DESC" in latest_sql
    assert all(params == ("fbref:match:a071faa8",) for _, params in captured)
    assert factory.connections[0].committed is True


def test_latest_content_guard_rejects_older_same_hash_observation():
    old_refresh = str(uuid.uuid4())
    latest_refresh = str(uuid.uuid4())

    def handler(sql, _params):
        if "FROM fbref_control.page_frontier" in sql:
            return [{"state": "fetched", "last_content_hash": "same"}], 1
        if "FROM fbref_control.fetch_attempt" in sql:
            return [
                {
                    "logical_refresh_id": latest_refresh,
                    "content_hash": "same",
                }
            ], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with store.guard_latest_content(
        "fbref:match:a071faa8", "same", old_refresh
    ) as latest:
        assert latest is False


def test_latest_content_guard_rejects_old_a_after_a_b_a_replay():
    first_a_refresh = str(uuid.uuid4())
    latest_a_refresh = str(uuid.uuid4())

    def handler(sql, _params):
        if "FROM fbref_control.page_frontier" in sql:
            return [{"state": "fetched", "last_content_hash": "hash-a"}], 1
        if "FROM fbref_control.fetch_attempt" in sql:
            return [
                {
                    "logical_refresh_id": latest_a_refresh,
                    "content_hash": "hash-a",
                }
            ], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with store.guard_latest_content(
        "fbref:match:a071faa8", "hash-a", first_a_refresh
    ) as latest:
        assert latest is False
    with store.guard_latest_content(
        "fbref:match:a071faa8", "hash-a", latest_a_refresh
    ) as latest:
        assert latest is True


def test_observation_claim_is_keyed_by_refresh_not_repeated_content_hash():
    refresh_id = str(uuid.uuid4())
    expiry = datetime(2026, 7, 11, 13, tzinfo=timezone.utc)
    state = {}

    def handler(sql, params):
        if "INSERT INTO fbref_control.observation_processing" in sql:
            state.setdefault(
                "row",
                {
                    "logical_refresh_id": refresh_id,
                    "parser_version": "page-v2",
                    "typed_parser_version": "typed-v3",
                    "stateful_parser_version": "discovery-v1",
                    "target_id": "fbref:match:a071faa8",
                    "content_hash": "same-hash",
                    "status": "pending",
                    "active_claim": False,
                },
            )
            return [], 1
        if "AS active_claim" in sql:
            return [dict(state["row"])], 1
        if "RETURNING lease_expires_at" in sql:
            state["row"].update(status="processing", active_claim=True)
            state["claim_token"] = params[0]
            return [{"lease_expires_at": expiry}], 1
        if "SET status = 'succeeded'" in sql:
            state["row"].update(status="succeeded", active_claim=False)
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    lease = store.claim_observation_processing(
        logical_refresh_id=refresh_id,
        target_id="fbref:match:a071faa8",
        content_hash="same-hash",
        parser_version="page-v2",
        typed_parser_version="typed-v3",
        stateful_parser_version="discovery-v1",
    )

    assert lease is not None
    assert lease.logical_refresh_id == refresh_id
    assert lease.content_hash == "same-hash"
    store.complete_observation_processing(
        lease, typed_status="succeeded", stateful_status="succeeded"
    )
    assert state["row"]["status"] == "succeeded"


def test_session_transport_failures_are_classified_not_unclassified():
    """#1122: re-solving on a fresh proxy is designed behaviour, so the run must
    not be branded red for the very failure the wave already resolved."""
    run_id = str(uuid.uuid4())
    captured = []

    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if "AS missing" in sql:
            return [{"count": 0}], 1
        if params:
            captured.append(params)
        return [], 0

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    store.get_run_summary(
        run_id,
        parser_version="page-current",
        typed_parser_version="typed-current",
        stateful_parser_version="discovery-current",
    )

    classified = [
        value
        for params in captured
        for value in params
        if isinstance(value, list) and "http_exception" in value
    ]
    assert classified, "run summary never passed its classified-error list"
    for error_class in (
        "warm_session_connection",
        "warm_session_timeout",
        "warm_session_rate_limit",
        "warm_session_forbidden",
        "warm_session_cloudflare",
        "LiveWavesExternalInterruption",
    ):
        assert error_class in classified[0]


def test_versioned_run_summary_uses_current_observation_and_parser_fences():
    executions = []
    run_id = str(uuid.uuid4())

    def handler(sql, params):
        executions.append((sql, params))
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if "AS missing" in sql:
            return [{"count": 0}], 1
        return [], 0

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    summary = store.get_run_summary(
        run_id,
        parser_version="page-current",
        typed_parser_version="typed-current",
        stateful_parser_version="discovery-current",
    )

    assert summary is not None
    versioned_sql = "\n".join(
        sql for sql, _ in executions
        if "dataset_manifest AS manifest" in sql or "AS missing" in sql
    )
    assert "fbref_control.observation_processing" in versioned_sql
    assert "observed.logical_refresh_id" in versioned_sql
    assert "observed.status = 'succeeded'" in versioned_sql
    versioned_params = [
        value
        for _, params in executions
        for value in (params or ())
        if isinstance(value, str)
        and value in {
            "page-current", "typed-current", "discovery-current"
        }
    ]
    assert "page-current" in versioned_params
    assert "typed-current" in versioned_params
    assert "discovery-current" in versioned_params


def test_successful_fetch_inventory_is_stably_paginated_and_json_safe():
    run_id = str(uuid.uuid4())
    after_attempt_id = str(uuid.uuid4())
    result_attempt_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [
            {
                "attempt_id": uuid.UUID(result_attempt_id),
                "run_id": uuid.UUID(run_id),
                "target_id": "fbref:match:096e63eb",
                "logical_refresh_id": uuid.UUID(refresh_id),
                "attempt_number": 2,
                "ordinal": 4,
                "page_kind": "match",
                "canonical_url": "https://fbref.com/en/matches/096e63eb",
                "source_ids": '{"competition_id":"602","season_id":"2025"}',
                "http_status": 200,
                "content_hash": "a" * 64,
                "raw_manifest_key": "raw/fetch.json",
                "decoded_bytes": 100,
                "compressed_bytes": 50,
                "wire_bytes": 75,
                "provider_billed_bytes": None,
                "http_request_count": 1,
                "http_status_history": [200],
                "etag": None,
                "last_modified": None,
                "transport_version": "http-v2",
                "session_version": "clearance-v3",
                "latency_ms": 25,
                "started_at": None,
                "finished_at": None,
            }
        ], 1

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    rows = store.list_successful_fetch_attempts(
        run_id,
        limit=25,
        after=(3, 1, after_attempt_id),
    )

    assert captured["params"] == (
        run_id,
        3,
        3,
        1,
        after_attempt_id,
        25,
    )
    assert "attempt.status = 'succeeded'" in captured["sql"]
    assert "target.ordinal, attempt.attempt_number" in captured["sql"]
    assert "ORDER BY target.ordinal, attempt.attempt_number" in captured["sql"]
    assert rows[0]["attempt_id"] == result_attempt_id
    assert rows[0]["run_id"] == run_id
    assert rows[0]["logical_refresh_id"] == refresh_id
    assert rows[0]["source_ids"] == {
        "competition_id": "602",
        "season_id": "2025",
    }
    with pytest.raises(ValueError, match="between 1 and 1000"):
        store.list_successful_fetch_attempts(run_id, limit=0)


def test_fetch_attempt_lineage_is_scoped_to_exact_run_and_refresh():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    attempt_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [
            {
                "attempt_id": uuid.UUID(attempt_id),
                "run_id": uuid.UUID(run_id),
                "target_id": "fbref:match:096e63eb",
                "logical_refresh_id": uuid.UUID(refresh_id),
                "attempt_number": 1,
                "status": "failed",
                "http_status": 200,
                "content_hash": "a" * 64,
                "raw_manifest_key": "raw/fetch.json",
                "decoded_bytes": 100,
                "compressed_bytes": 50,
                "wire_bytes": 75,
                "provider_billed_bytes": 80,
                "http_request_count": 1,
                "http_status_history": [200],
                "etag": None,
                "last_modified": None,
                "transport_version": "http-v2",
                "session_version": "clearance-v3",
                "latency_ms": 25,
                "started_at": None,
                "finished_at": None,
            }
        ], 1

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    rows = store.list_fetch_attempts_for_refresh(run_id, refresh_id)

    assert captured["params"] == (run_id, refresh_id)
    assert "WHERE run_id = %s AND logical_refresh_id = %s" in captured["sql"]
    assert rows[0]["attempt_id"] == attempt_id
    assert rows[0]["run_id"] == run_id
    assert rows[0]["logical_refresh_id"] == refresh_id


def test_cleanup_evidence_uses_database_clock_and_active_ownership():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return [
            {
                "run_id": uuid.UUID(run_id),
                "run_status": "succeeded",
                "active_fetch_lease": False,
                "active_budget_reservation": 0,
                "active_observation_processing": False,
            }
        ], 1

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    evidence = store.get_observation_cleanup_evidence(refresh_id)

    assert evidence == {
        "run_id": run_id,
        "run_status": "succeeded",
        "active_fetch_lease": False,
        "active_budget_reservation": False,
        "active_observation_processing": False,
    }
    assert captured["params"] == (refresh_id,)
    assert captured["sql"].count("clock_timestamp()") == 1
    assert "frontier.target_id = target.target_id" in captured["sql"]
    assert "frontier.lease_run_id = target.run_id" in captured["sql"]
    assert "frontier.lease_expires_at > clock_timestamp()" in captured["sql"]
    assert "reservation.status = 'reserved'" in captured["sql"]
    assert "processing.status = 'processing'" in captured["sql"]
    processing_clause = captured["sql"].split(
        "FROM fbref_control.observation_processing", 1
    )[1].split(") AS active_observation_processing", 1)[0]
    assert "lease_expires_at" not in processing_clause


def test_reaper_locks_frontier_before_conservative_reservation_settlement():
    run_id = str(uuid.uuid4())
    target_id = "fbref:match:a071faa8"
    refresh_id = str(uuid.uuid4())
    claim_token = str(uuid.uuid4())
    lease_epoch = 7
    reservation = {
        "reservation_id": str(uuid.uuid4()),
        "run_id": run_id,
        "logical_refresh_id": refresh_id,
        "requests_reserved": 22,
        "bytes_reserved": 6 * 1024 * 1024,
        "requests_used": None,
        "bytes_used": None,
        "status": "reserved",
    }
    run = {
        "requests_reserved": 22,
        "bytes_reserved": 6 * 1024 * 1024,
        "requests_used": 0,
        "bytes_used": 0,
    }
    stages = []

    def handler(sql, params):
        if "SELECT DISTINCT lease_run_id AS run_id" in sql:
            stages.append("runs_discovered")
            return [{"run_id": run_id}], 1
        if "SELECT run_id FROM fbref_control.crawl_run" in sql:
            assert stages == ["runs_discovered"]
            assert params == ([run_id],)
            stages.append("run_locked")
            return [{"run_id": run_id}], 1
        if "SELECT target_id, claim_token, lease_epoch" in sql:
            assert stages == ["runs_discovered", "run_locked"]
            assert params == ([run_id],)
            stages.append("frontier_locked")
            return [
                {
                    "target_id": target_id,
                    "claim_token": claim_token,
                    "lease_epoch": lease_epoch,
                    "lease_run_id": run_id,
                    "lease_refresh_id": refresh_id,
                }
            ], 1
        if "SELECT reservation.*" in sql:
            assert stages == [
                "runs_discovered",
                "run_locked",
                "frontier_locked",
            ]
            assert params == (run_id, refresh_id)
            stages.append("reservation_locked")
            return [dict(reservation)], 1
        if "UPDATE fbref_control.budget_reservation" in sql:
            reservation.update(
                status="settled",
                requests_used=reservation["requests_reserved"],
                bytes_used=reservation["bytes_reserved"],
            )
            return [], 1
        if "SET requests_reserved = requests_reserved -" in sql:
            run["requests_reserved"] = 0
            run["bytes_reserved"] = 0
            run["requests_used"] = 22
            run["bytes_used"] = 6 * 1024 * 1024
            return [], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            assert params == (
                run_id,
                target_id,
                refresh_id,
                claim_token,
                lease_epoch,
            )
            return [], 1
        if "UPDATE fbref_control.run_target" in sql:
            assert params == (run_id, target_id, refresh_id)
            return [], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            assert params == (
                target_id,
                claim_token,
                lease_epoch,
                run_id,
                refresh_id,
            )
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    assert store.reap_expired_leases() == 1
    assert reservation["status"] == "settled"
    assert reservation["requests_used"] == 22
    assert reservation["bytes_used"] == 6 * 1024 * 1024
    assert stages == [
        "runs_discovered",
        "run_locked",
        "frontier_locked",
        "reservation_locked",
    ]
    assert run == {
        "requests_reserved": 0,
        "bytes_reserved": 0,
        "requests_used": 22,
        "bytes_used": 6 * 1024 * 1024,
    }


def test_abort_run_is_idempotent_settles_budget_and_releases_targets():
    run_id = str(uuid.uuid4())
    state = {"status": "running"}
    reservation = {
        "reservation_id": str(uuid.uuid4()),
        "run_id": run_id,
        "logical_refresh_id": str(uuid.uuid4()),
        "requests_reserved": 22,
        "bytes_reserved": 6 * 1024 * 1024,
        "requests_used": None,
        "bytes_used": None,
        "status": "reserved",
    }
    stages = []
    lock_orders = []

    def handler(sql, _params):
        if "SELECT status FROM fbref_control.crawl_run" in sql:
            stages.clear()
            stages.append("run_locked")
            return [dict(state)], 1
        if "SELECT target_id FROM fbref_control.page_frontier" in sql:
            assert stages == ["run_locked"]
            stages.append("frontier_locked")
            rows = (
                [{"target_id": "fbref:match:a071faa8"}]
                if state["status"] == "running"
                else []
            )
            return rows, len(rows)
        if "SELECT * FROM fbref_control.budget_reservation" in sql:
            assert stages == ["run_locked", "frontier_locked"]
            stages.append("reservation_locked")
            lock_orders.append(tuple(stages))
            rows = [dict(reservation)] if reservation["status"] == "reserved" else []
            return rows, len(rows)
        if (
            "SELECT session_id" in sql
            and "FROM fbref_control.clearance_session " in sql
        ):
            stages.append("clearance_locked")
            return [], 0
        if "FROM fbref_control.clearance_session_tail_reservation" in sql:
            stages.append("tail_locked")
            return [], 0
        if "FROM fbref_control.clearance_session_page_accounting" in sql:
            stages.append("page_locked")
            return [], 0
        if "UPDATE fbref_control.budget_reservation" in sql:
            reservation.update(
                status="settled",
                requests_used=reservation["requests_reserved"],
                bytes_used=reservation["bytes_reserved"],
            )
            return [], 1
        if "SET requests_reserved = requests_reserved -" in sql:
            return [], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            return [], int(state["status"] == "running")
        if "UPDATE fbref_control.run_target" in sql:
            return [], 2 if state["status"] == "running" else 0
        if "UPDATE fbref_control.page_frontier" in sql:
            return [], int(state["status"] == "running")
        if "UPDATE fbref_control.clearance_session_tail_reservation" in sql:
            return [], 0
        if "UPDATE fbref_control.clearance_session" in sql:
            return [], int(state["status"] == "running")
        if "SET status = 'failed'" in sql:
            changed = state["status"] == "running"
            state["status"] = "failed"
            return [], int(changed)
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    first = store.abort_run(
        run_id,
        error_class="AirflowDagFailure",
        error_message="terminal task failure",
    )
    second = store.abort_run(run_id)

    assert first == {
        "run_id": run_id,
        "status": "failed",
        "aborted": True,
        "reservations_settled": 1,
        "attempts_failed": 1,
        "targets_failed": 2,
        "targets_released": 1,
        "sessions_closed": 1,
    }
    assert second["status"] == "failed"
    assert second["reservations_settled"] == 0
    assert second["targets_released"] == 0
    assert reservation["status"] == "settled"
    assert state["status"] == "failed"
    assert lock_orders == [
        ("run_locked", "frontier_locked", "reservation_locked"),
        ("run_locked", "frontier_locked", "reservation_locked"),
    ]


def test_bind_reservation_uses_terminal_lock_order():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    reservation_id = str(uuid.uuid4())
    lease = TargetLease(
        attempt_id=str(uuid.uuid4()),
        run_id=run_id,
        target_id="fbref:match:a071faa8",
        logical_refresh_id=refresh_id,
        canonical_url="https://fbref.com/en/matches/a071faa8",
        page_kind="match",
        source_ids={"match_id": "a071faa8"},
        claim_token=str(uuid.uuid4()),
        lease_epoch=3,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=datetime(2026, 7, 11, 13, tzinfo=timezone.utc),
    )
    stages = []

    def handler(sql, params):
        if "SELECT status FROM fbref_control.crawl_run" in sql:
            assert params == (run_id,)
            stages.append("run_locked")
            return [{"status": "running"}], 1
        if "SELECT target_id FROM fbref_control.page_frontier" in sql:
            assert stages == ["run_locked"]
            stages.append("frontier_locked")
            return [{"target_id": lease.target_id}], 1
        if "FROM fbref_control.budget_reservation" in sql:
            assert stages == ["run_locked", "frontier_locked"]
            assert params == (reservation_id, run_id, refresh_id)
            stages.append("reservation_locked")
            return [{"logical_refresh_id": refresh_id}], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            assert stages == [
                "run_locked",
                "frontier_locked",
                "reservation_locked",
            ]
            stages.append("attempt_locked")
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    store.bind_reservation(lease, reservation_id)

    assert stages == [
        "run_locked",
        "frontier_locked",
        "reservation_locked",
        "attempt_locked",
    ]


def test_start_run_reanimates_a_failed_crawl_run_without_touching_the_ledger():
    # A rerun after ``airflow tasks clear`` hits the same deterministic
    # run_id that abort_run left 'failed' (#1102). The reanimation may only
    # flip status/finished_at and return claimable aborted targets to
    # 'retry': the monotonic ledger carries the previous attempts' spend
    # that the retry subprocess subtracts (#1107).
    run_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        if sql.startswith("SELECT status, run_type, metadata"):
            return [
                {"status": "failed", "run_type": "current", "metadata": {}}
            ], 1
        if "UPDATE fbref_control.crawl_run" in sql:
            captured["crawl_sql"] = sql
            captured["crawl_params"] = params
            return [], 1
        if "UPDATE fbref_control.run_target" in sql:
            captured["target_sql"] = sql
            captured["target_params"] = params
            return [], 3
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    store.start_run(run_id)

    set_clause, where_clause = captured["crawl_sql"].split(" WHERE ", 1)
    assert "finished_at = NULL" in set_clause
    assert "status = 'failed'" in where_clause
    for ledger_column in (
        "requests_used",
        "bytes_used",
        "requests_reserved",
        "bytes_reserved",
        "budget_exceeded",
        "metadata",
    ):
        assert ledger_column not in set_clause
    assert captured["crawl_params"] == (run_id,)
    target_sql = captured["target_sql"]
    assert "SET status = 'retry'" in target_sql
    assert "target.status IN ('failed', 'skipped')" in target_sql
    assert "frontier.state IN ('queued', 'retry')" in target_sql
    # A backed-off page would come back as unfinished-but-unclaimable and
    # re-wedge the wave gate; a page open in another live run must never be
    # opened twice (mirror of the cohort admission guard).
    assert "frontier.retry_after IS NULL" in target_sql
    assert "frontier.next_fetch_at IS NULL" in target_sql
    assert "NOT EXISTS" in target_sql
    assert "outstanding.status IN ( 'pending', 'leased', 'retry' )" in target_sql
    assert "outstanding_run.status IN ('pending', 'running')" in target_sql
    assert "outstanding.run_id <> target.run_id" in target_sql
    assert captured["target_params"] == (run_id,)


def test_start_run_without_reopen_targets_only_flips_the_run_row():
    # The validate path finishes the run immediately after reanimation, so
    # it must not reopen targets into a run that becomes succeeded at once.
    run_id = str(uuid.uuid4())

    def handler(sql, _params):
        if sql.startswith("SELECT status, run_type, metadata"):
            return [
                {"status": "failed", "run_type": "current", "metadata": {}}
            ], 1
        if "UPDATE fbref_control.crawl_run" in sql:
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    store.start_run(run_id, reopen_targets=False)


def test_run_summary_does_not_brand_a_reclaimed_cancelled_prior_a_duplicate():
    # A reanimated run re-claims its former 'skipped' targets whose only
    # prior attempts are 'cancelled' (UnfetchedRequeue).  The duplicate
    # fetch counter must accept such priors as justification (#1102), or
    # every resume goes permanently red AFTER spending budget on refetch.
    sql_source = inspect.getsource(ControlStore.get_run_summary)
    assert "'failed', 'expired', 'cancelled'" in sql_source


def test_start_run_pending_path_neither_resets_finished_at_nor_targets():
    run_id = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        if sql.startswith("SELECT status, run_type, metadata"):
            return [
                {"status": "pending", "run_type": "current", "metadata": {}}
            ], 1
        if "UPDATE fbref_control.crawl_run" in sql:
            captured["crawl_sql"] = sql
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    store.start_run(run_id)

    set_clause = captured["crawl_sql"].split(" WHERE ", 1)[0]
    assert "finished_at" not in set_clause


@pytest.mark.parametrize(
    "row",
    [
        None,
        {"status": "succeeded", "run_type": "current", "metadata": {}},
        {"status": "failed", "run_type": "publication", "metadata": {}},
        {
            "status": "failed",
            "run_type": "current",
            "metadata": {"raw_fetch_attempt_snapshot": {"attempts": []}},
        },
    ],
)
def test_start_run_still_refuses_a_terminal_run(row):
    # 'succeeded', terminal publication generations, sealed runs (their
    # raw-audit snapshot is create-once) and unknown run ids all stay
    # StateConflict — reanimation is only for aborted crawl runs.
    run_id = str(uuid.uuid4())

    def handler(sql, _params):
        if sql.startswith("SELECT status, run_type, metadata"):
            return ([row] if row is not None else []), (
                1 if row is not None else 0
            )
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with pytest.raises(StateConflict, match="cannot be started"):
        store.start_run(run_id)


def test_abort_run_never_downgrades_a_succeeded_run():
    run_id = str(uuid.uuid4())
    executions = []

    def handler(sql, _params):
        executions.append(sql)
        if "SELECT status FROM fbref_control.crawl_run" in sql:
            return [{"status": "succeeded"}], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    result = store.abort_run(run_id)

    assert result["status"] == "succeeded"
    assert result["aborted"] is False
    assert len(executions) == 1


def test_raw_recovery_reattributes_network_metrics_to_reserved_source_attempt():
    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    source_attempt_id = str(uuid.uuid4())
    recovery_attempt_id = str(uuid.uuid4())
    lease = TargetLease(
        attempt_id=recovery_attempt_id,
        run_id=run_id,
        target_id="fbref:competition_index:all",
        logical_refresh_id=refresh_id,
        canonical_url="https://fbref.com/en/comps",
        page_kind="competition_index",
        source_ids={"competition_index": "all"},
        claim_token=str(uuid.uuid4()),
        lease_epoch=2,
        attempt_number=2,
        leased_by="recovery-worker",
        lease_expires_at=datetime(2026, 7, 11, 13, tzinfo=timezone.utc),
    )
    captured = {}

    def handler(sql, params):
        if "UPDATE fbref_control.page_frontier" in sql:
            return [{"target_id": lease.target_id}], 1
        if "UPDATE fbref_control.run_target" in sql:
            return [], 1
        if "SET status = 'succeeded'" in sql:
            captured["recovery"] = params
            return [], 1
        if "SET reservation_id = COALESCE" in sql:
            captured["source"] = params
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    store.complete_fetch(
        lease,
        http_status=200,
        content_hash="a" * 64,
        raw_manifest_key=f"raw/{refresh_id}.json",
        decoded_bytes=100,
        compressed_bytes=50,
        wire_bytes=123,
        provider_billed_bytes=200,
        latency_ms=10,
        transport_version="source-transport",
        session_version=str(uuid.uuid4()),
        recovered_from_attempt_id=source_attempt_id,
    )

    recovery = captured["recovery"]
    assert recovery[3:7] == (0, 0, 0, None)
    assert recovery[7:9] == (0, [])
    assert recovery[11:14] == ("raw-recovery", None, 0)
    source = captured["source"]
    assert source[0] == make_budget_reservation_id(source_attempt_id)
    assert source[1:8] == (
        200,
        "a" * 64,
        f"raw/{refresh_id}.json",
        100,
        50,
        123,
        200,
    )
    assert source[8:10] == (1, [200])
    summary_source = inspect.getsource(ControlStore.get_run_summary)
    assert "attempt.raw_manifest_key IS NOT NULL" in summary_source
    assert "sum(attempt.wire_bytes) FILTER" in summary_source
    assert "sum(attempt.http_request_count) FILTER" in summary_source
    assert "array_positions(" in summary_source
    assert "attempt.http_request_count - 1" in summary_source
    assert "500, 502, 503, 504" in summary_source


def test_a_failed_registry_snapshot_can_be_replaced_by_a_successful_retry():
    """A failed snapshot records what our parse did, not what the source said.
    Freezing it would poison the (parser, page) pair forever — the retry that
    fixes the parser could never record its result, and the target would stay
    stuck until the parser version changed."""
    snapshot_id = str(uuid.uuid4())
    run_id = str(uuid.uuid4())
    fetched_at = datetime(2026, 7, 13, 12, tzinfo=timezone.utc)
    updates = []

    def handler(sql, params):
        if "INSERT INTO fbref_control.registry_snapshot" in sql:
            return [], 0
        if "UPDATE fbref_control.registry_snapshot" in sql:
            updates.append(params)
            return [], 1
        if "FROM fbref_control.registry_snapshot" in sql:
            return [{
                "run_id": run_id,
                "source": "fbref",
                "content_hash": "abc123",
                "successful": False,
                "fetched_at": fetched_at,
                "metadata": {"page_kind": "competition"},
            }], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    store.create_registry_snapshot(
        snapshot_id=snapshot_id,
        run_id=run_id,
        fetched_at=fetched_at,
        successful=True,
        content_hash="abc123",
        metadata={"page_kind": "competition"},
    )

    assert len(updates) == 1
    assert True in updates[0]


def test_a_successful_registry_snapshot_stays_immutable():
    """Evidence about the source itself must never be rewritten."""
    snapshot_id = str(uuid.uuid4())
    run_id = str(uuid.uuid4())
    fetched_at = datetime(2026, 7, 13, 12, tzinfo=timezone.utc)

    def handler(sql, _params):
        if "INSERT INTO fbref_control.registry_snapshot" in sql:
            return [], 0
        if "UPDATE fbref_control.registry_snapshot" in sql:
            raise AssertionError("a successful snapshot must not be updated")
        if "FROM fbref_control.registry_snapshot" in sql:
            return [{
                "run_id": run_id,
                "source": "fbref",
                "content_hash": "abc123",
                "successful": True,
                "fetched_at": fetched_at,
                "metadata": {"page_kind": "competition"},
            }], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )

    with pytest.raises(StateConflict, match="different evidence"):
        store.create_registry_snapshot(
            snapshot_id=snapshot_id,
            run_id=run_id,
            fetched_at=fetched_at,
            successful=False,
            content_hash="abc123",
            metadata={"page_kind": "competition"},
        )


def test_requeued_failure_clears_backoff_and_skips_this_runs_target():
    """The requeue path is 'the failure was ours': it hands the page back with
    no timed backoff and closes this run's target as skipped.

    The live wave depends on both halves.  ``retry_after`` is nulled whatever
    delay the caller passes, so a caller asking for one is asking for nothing;
    and 'skipped' is what keeps a deferred target out of the rest of this run,
    because ``claim_targets`` only takes 'pending'/'retry' run targets.
    """

    run_id = str(uuid.uuid4())
    refresh_id = str(uuid.uuid4())
    lease = TargetLease(
        attempt_id=str(uuid.uuid4()),
        run_id=run_id,
        target_id="fbref:squad:b49d1b16",
        logical_refresh_id=refresh_id,
        canonical_url="https://fbref.com/en/squads/b49d1b16/2018-2019/x-Stats",
        page_kind="squad",
        source_ids={"squad_id": "b49d1b16"},
        claim_token=str(uuid.uuid4()),
        lease_epoch=2,
        attempt_number=2,
        leased_by="worker-1",
        lease_expires_at=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )
    seen = {}

    def handler(sql, params):
        if "UPDATE fbref_control.page_frontier" in sql:
            seen["frontier_sql"] = sql
            seen["frontier_params"] = params
            return [{"target_id": lease.target_id}], 1
        if "UPDATE fbref_control.run_target" in sql:
            seen["target_status"] = params[0]
            return [], 1
        if "UPDATE fbref_control.fetch_attempt" in sql:
            seen["attempt_status"] = "failed" in sql
            return [], 1
        raise AssertionError(sql)

    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(handler),
    )
    store.fail_fetch(
        lease,
        error_class="http_status",
        error_message="FBref warm session was rejected",
        retry_delay_seconds=900,
        permanent=False,
        requeue=True,
        http_status=403,
    )

    # state, then the CASE flag that decides whether retry_after survives,
    # then the delay the flag discards.
    assert seen["frontier_params"][0] == "queued"
    assert seen["frontier_params"][1] is True
    assert seen["frontier_params"][2] == 900
    assert "retry_after = CASE WHEN %s THEN NULL" in " ".join(
        seen["frontier_sql"].split()
    )
    assert seen["target_status"] == "skipped"
    assert seen["attempt_status"] is True


def test_batch_latest_content_guard_uses_one_connection_in_target_order():
    latest_refresh = str(uuid.uuid4())
    stale_refresh = str(uuid.uuid4())
    captured = []

    def handler(sql, params):
        captured.append((sql, params))
        target = params[0]
        if "FROM fbref_control.page_frontier" in sql:
            if target == "fbref:match:bbbb":
                return [{"state": "leased", "last_content_hash": "h"}], 1
            return [{"state": "fetched", "last_content_hash": "h"}], 1
        if "FROM fbref_control.fetch_attempt" in sql:
            return [
                {"logical_refresh_id": latest_refresh, "content_hash": "h"}
            ], 1
        raise AssertionError(sql)

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    with store.guard_latest_contents([
        ("fbref:match:cccc", "h", stale_refresh),
        ("fbref:match:aaaa", "h", latest_refresh),
        ("fbref:match:bbbb", "h", latest_refresh),
    ]) as verdicts:
        assert verdicts == {
            "fbref:match:aaaa": True,
            "fbref:match:bbbb": None,
            "fbref:match:cccc": False,
        }
        assert factory.connections[0].committed is False

    assert len(factory.connections) == 1
    assert factory.connections[0].committed is True
    locked = [
        params[0]
        for sql, params in captured
        if "FOR NO KEY UPDATE" in sql
    ]
    assert locked == [
        "fbref:match:aaaa",
        "fbref:match:bbbb",
        "fbref:match:cccc",
    ]


def test_batch_latest_content_guard_rolls_back_on_body_error():
    refresh = str(uuid.uuid4())

    def handler(sql, _params):
        if "FROM fbref_control.page_frontier" in sql:
            return [{"state": "fetched", "last_content_hash": "h"}], 1
        return [{"logical_refresh_id": refresh, "content_hash": "h"}], 1

    factory = FakeFactory(handler)
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    with pytest.raises(RuntimeError, match="typed write failed"):
        with store.guard_latest_contents([("fbref:match:aaaa", "h", refresh)]):
            raise RuntimeError("typed write failed")

    assert factory.connections[0].rolled_back is True
    assert factory.connections[0].committed is False


def test_batch_latest_content_guard_empty_opens_no_connection():
    factory = FakeFactory(lambda sql, _params: (_ for _ in ()).throw(
        AssertionError(sql)
    ))
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=factory,
    )

    with store.guard_latest_contents([]) as verdicts:
        assert verdicts == {}

    assert factory.connections == []


def test_batch_latest_content_guard_rejects_duplicate_target():
    store = ControlStore(
        "postgresql://airflow:pw@postgres/airflow",
        connection_factory=FakeFactory(lambda *_: ([], 0)),
    )
    refresh = str(uuid.uuid4())

    with pytest.raises(ValueError, match="duplicate"):
        with store.guard_latest_contents([
            ("fbref:match:aaaa", "h", refresh),
            ("fbref:match:aaaa", "h", refresh),
        ]):
            pass


def test_1325_normalization_preserves_fences_and_backoff():
    statements = []
    def handler(sql, params):
        statements.append(sql)
        if "SELECT frontier.target_id FROM fbref_control.page_frontier" in sql:
            return [{"target_id": "season"}], 1
        return [], 0
    store = ControlStore("postgresql://unused/test", connection_factory=FakeFactory(handler))
    assert store.normalize_current_enrichment() == 0
    assert store.normalize_current_enrichment() == 0
    assert statements[0] == statements[2] and statements[1] == statements[3]
    assert "FOR UPDATE OF frontier SKIP LOCKED" in statements[0]
    sql = statements[1]
    assert "frontier.target_id = ANY(%s::text[])" in sql
    assert "IS DISTINCT FROM" in sql
    assert "frontier.state IN ('queued', 'retry', 'fetched')" in sql
    assert "member.status IN ('pending', 'leased', 'retry')" in sql
    assert "run.status IN ('pending', 'running')" in sql
    assignment = sql[sql.index("SET refresh_policy"):sql.index("FROM desired")]
    assert "retry_after" not in assignment and "state =" not in assignment
    assert "next_fetch_at" not in assignment
    assert "frontier.next_fetch_at) IS DISTINCT FROM" not in sql
    assert "has_current_ownership" in sql and "canonical_scope" in sql
    assert "'monthly', 50, 664" in sql and "'weekly', 60, 160" in sql


@pytest.mark.parametrize("limit,cap", [(1, 0), (3, 0), (4, 1), (25, 6)])
def test_1325_due_and_claim_cap_old_cohorts_and_small_budget(limit, cap):
    seen = {}
    run_id = str(uuid.uuid4())
    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running"}], 1
        if "END AS admission_tier" in sql:
            seen["due"] = sql
            return [], 0
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        return _claim_sql_probe(run_id, seen)(sql, params)
    store = ControlStore("postgresql://unused/test", connection_factory=FakeFactory(handler))
    assert store.create_due_run_cohort(run_id, limit=limit) == []
    assert store.claim_targets(run_id, "test", limit=limit) == []
    assert f"eligible.kind_ordinal <= {cap}" in seen["due"]
    assert f"claim_order.kind_ordinal <= {cap}" in seen["sql"]
    case = seen["due"].split("END AS admission_tier")[0]
    assert "('season', 'season_stats', 'squad')" in case
    assert "WHEN frontier.page_kind IN ('match', 'schedule') THEN 0" in seen["sql"]
    assert "THEN 2 ELSE 1 END," in seen["sql"]
    assert "THEN frontier.priority ELSE 0 END DESC, target.ordinal" in seen["sql"]


@pytest.mark.parametrize("frozen", [False, True])
def test_1325_explicit_acceptance_keeps_all_seven_enrichment_members(frozen):
    run_id = str(uuid.uuid4())
    seen = {}
    target_ids = ["season", *[f"stats-{i}" for i in range(5)], "squad"]
    metadata = {
        "acceptance_profile": True,
        "execution_mode": "acceptance_nonpublishing",
        "acceptance_cohort": {"target_ids": target_ids} if frozen else {},
    }
    probe = _claim_sql_probe(run_id, seen)

    def handler(sql, params):
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [{"status": "running", "metadata": metadata}], 1
        if "SET status = 'skipped'" in sql:
            # An external urgent match must not remove frozen members.
            assert "AND NOT %s" in sql
            assert params == (run_id, frozen, run_id)
            seen["handback"] = True
            return [], 0
        return probe(sql, params)

    store = ControlStore("postgresql://unused/test", connection_factory=FakeFactory(handler))
    store.claim_targets(run_id, "acceptance", limit=25)
    assert seen["handback"]
    # Seven enrichment members must pass even alongside the mandatory spine.
    assert f"WHERE ({frozen} OR NOT claim_order.enrichment" in seen["sql"]
    assert "claim_order.kind_ordinal <= 6" in seen["sql"]


def test_1325_urgent_handback_excludes_all_existing_run_members():
    """A requeued/skipped match cannot be admitted again in the same run."""
    run_id = str(uuid.uuid4())
    seen = {}
    probe = _claim_sql_probe(run_id, seen)

    def handler(sql, params):
        if "SET status = 'skipped'" in sql:
            membership = " ".join(sql.split())
            assert "member.target_id = urgent.target_id" in membership
            assert (
                "AND (member.run_id = %s OR ( "
                "member.status IN ('pending', 'leased', 'retry') "
                "AND owner.status IN ('pending', 'running') ))"
            ) in membership
            assert params == (run_id, False, run_id)
            seen["handback"] = True
        return probe(sql, params)

    store = ControlStore(
        "postgresql://unused/test", connection_factory=FakeFactory(handler)
    )
    assert store.claim_targets(run_id, "current", limit=25) == []
    assert seen["handback"]


@pytest.mark.parametrize('outcome', ['completed', 'already_succeeded', 'lost'])
def test_processing_measurement_is_atomic_with_fenced_completion(monkeypatch, outcome):
    from scrapers.fbref.control import LeaseLost
    from scrapers.fbref.control.models import ObservationLease
    from scrapers.fbref.control import store as module

    now = [10.0]
    monkeypatch.setattr(module.time, 'monotonic', lambda: now[0])
    lease = ObservationLease(
        logical_refresh_id=str(uuid.uuid4()), target_id='target', content_hash='hash',
        parser_version='page', typed_parser_version='typed', stateful_parser_version='stateful',
        claim_token=str(uuid.uuid4()), lease_expires_at=datetime.now(timezone.utc),
    )

    def handler(sql, params):
        if "SET status = 'succeeded'" in sql:
            assert "status = 'processing' AND claim_token = %s" in sql
            assert params[-1] == lease.claim_token
            now[0] += 0.125
            return [], int(outcome == 'completed')
        if 'SET processing_work_ms' in sql:
            assert params == (30125, lease.logical_refresh_id, 'page', 'typed', 'stateful')
            return [], 1
        return [{'status': 'succeeded' if outcome == 'already_succeeded' else 'processing'}], 1

    factory = FakeFactory(handler)
    store = ControlStore('postgresql://unused/db', connection_factory=factory)
    if outcome == 'lost':
        with pytest.raises(LeaseLost):
            store.complete_observation_processing(lease, typed_status='skipped', stateful_status='succeeded', processing_work_ms=30000)
    else:
        store.complete_observation_processing(lease, typed_status='skipped', stateful_status='succeeded', processing_work_ms=30000)
    connection = factory.connections[0]
    assert connection.committed == (outcome != 'lost')
    assert sum('SET processing_work_ms' in sql for sql, _ in connection.fake_cursor.executions) == (outcome == 'completed')


def test_processing_work_migration_preserves_unknown_old_measurements():
    migration = next(m for m in MIGRATIONS if m.version == 14)
    assert migration.version == 14
    assert migration.name == 'observation_processing_work'
    sql = ' '.join(migration.statements)
    assert 'ADD COLUMN processing_work_ms bigint' in sql
    assert 'CHECK (processing_work_ms >= 0)' in sql
    assert 'DEFAULT' not in sql and 'UPDATE' not in sql and 'NOT NULL' not in sql


@pytest.mark.parametrize("state,newer,same_hash", [
    ("fetched", False, True), ("leased", False, True),
    ("fetched", True, True), ("fetched", False, False),
])
def test_incomplete_match_refetch_fences_refresh_hash_and_new_lease(state, newer, same_hash):
    refresh = str(uuid.uuid4())
    def handler(sql, params):
        if "SELECT state, last_content_hash" in sql:
            assert "FOR NO KEY UPDATE" in sql
            return [{"state": state, "last_content_hash": "a" if same_hash else "b"}], 1
        if "SELECT logical_refresh_id, content_hash" in sql:
            assert "ORDER BY lease_epoch DESC, attempt_number DESC" in sql
            return [{"logical_refresh_id": str(uuid.uuid4()) if newer else refresh,
                     "content_hash": "a"}], 1
        if "INSERT INTO fbref_control.incomplete_match_refetch" in sql:
            assert "retry.logical_refresh_id <> EXCLUDED.logical_refresh_id" in sql
            assert "retry.window_started_at > clock_timestamp() - %s * interval '1 day'" in sql
            assert params[-1] == 7
            return [{"attempts": 2}], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            assert "last_etag = NULL, last_modified = NULL" in sql
            assert params == (3, 3, "match")
            return [], 1
        pytest.fail(sql)
    factory = FakeFactory(handler)
    store = ControlStore("postgresql://unused/db", connection_factory=factory)
    expected = state == "fetched" and not newer and same_hash
    assert store.schedule_incomplete_match_refetch("match", content_hash="a", logical_refresh_id=refresh) == expected
    statements = factory.connections[0].fake_cursor.executions
    assert any("UPDATE fbref_control.page_frontier" in sql for sql, _ in statements) == expected


def test_incomplete_match_replay_or_exhaustion_does_not_reschedule():
    factory = FakeFactory(lambda sql, params: ([], 0))
    store = ControlStore("postgresql://unused/db", connection_factory=factory)
    store._latest_content_verdict = lambda *_: True
    assert not store.schedule_incomplete_match_refetch("match", content_hash="a", logical_refresh_id=uuid.uuid4())
    assert not any("UPDATE fbref_control.page_frontier" in sql for sql, _ in factory.connections[0].fake_cursor.executions)


def test_gender_gate_counts_entire_frontier_including_inherited_and_quarantined_targets():
    run_id = str(uuid.uuid4())
    def handler(sql, params):
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "current"}], 1
        if "AS classified_count" in sql:
            assert "LEFT JOIN fbref_control.page_scope_summary" in sql
            assert "competition_registry" not in sql
            assert "WHERE frontier.state NOT IN" in sql  # FILTER only; all rows stay in count.
            assert "scope.gender_classified" in sql and "scope.pending" in sql
            assert "frontier.page_kind <> 'competition_index'" in sql
            assert "page_scope_registry_dirty" in sql
            return [
                {"gender": "male", "count": 1, "active_count": 1, "classified_count": 1},
                {"gender": "female", "count": 2, "active_count": 1, "classified_count": 2},
                {"gender": "mixed", "count": 1, "active_count": 1, "classified_count": 1},
                {"gender": "unknown", "count": 1, "active_count": 1, "classified_count": 1},
            ], 4
        return [], 0
    store = ControlStore("postgresql://unused/db", connection_factory=FakeFactory(handler))
    summary = store.get_run_summary(run_id)
    assert summary["frontier_gender_total"] == summary["frontier_gender_classified"] == 5
    assert summary["frontier_gender_counts"] == {"male": 1, "female": 2, "mixed": 1, "unknown": 1}
    assert summary["female_downstream_targets"] == 2
    assert summary["unknown_gender_downstream_targets"] == 1


def test_gender_backfill_rolls_back_and_resumes_the_same_keyset_batch():
    checkpoint = [""]
    def handler(sql, params):
        if "SELECT after_target_id FROM fbref_control.page_gender_backfill" in sql:
            return [{"after_target_id": checkpoint[0]}], 1
        if "WHERE target_id > %s ORDER BY target_id LIMIT %s FOR NO KEY UPDATE" in sql:
            assert params == ("", 2)
            return [{"target_id": "a"}, {"target_id": "b"}], 2
        if "UPDATE fbref_control.page_gender_backfill" in sql:
            checkpoint[0] = params[0]
        return [], 0
    factory = FakeFactory(handler)
    store = ControlStore("postgresql://unused/db", connection_factory=factory)
    def fail_refresh(*_):
        raise TimeoutError("batch timeout")
    store._refresh_scope_summaries = fail_refresh
    with pytest.raises(TimeoutError):
        store.backfill_page_gender_classes(batch_size=2)
    assert factory.connections[0].rolled_back and checkpoint == [""]
    refreshed = []
    store._refresh_scope_summaries = lambda cursor, targets: refreshed.extend(targets)
    result = store.backfill_page_gender_classes(batch_size=2)
    assert refreshed == ["a", "b"] and checkpoint == ["b"]
    assert result == {"processed": 2, "after_target_id": "b", "done": False}
    assert factory.connections[1].committed


def test_schedule_recovery_inventory_includes_completed_roots_and_pages_denominator():
    def handler(sql, params):
        assert "competition.gender = 'male'" in sql
        assert "season.present" in sql and "competition.crawl_state = 'active'" in sql
        assert "current_scope_lifecycle' = 'discontinued'" in sql
        assert "#superseded:" in sql
        assert "root.state AS root_state" in sql
        assert "root.last_http_status AS root_http_status" in sql
        assert "schedule.last_http_status AS schedule_http_status" in sql
        assert "frontier.state = 'fetched'" not in sql
        assert "root.state =" not in sql
        assert "attempt.status = 'succeeded'" in sql
        assert "observed.validation_status = 'succeeded'" in sql
        assert "ORDER BY edition.sort_year, season.competition_id, season.season_id" in sql
        assert params[2:] == (-2025, -2025, "9", "2024-2025", 2)
        return [{"competition_id": "9", "season_id": "2023-2024", "sort_year": -2024}], 1

    factory = FakeFactory(handler)
    store = ControlStore("postgresql://test/db", connection_factory=factory)
    rows = store.list_schedule_recovery_seasons(limit=2, after=(-2025, "9", "2024-2025"))
    assert rows[0]["season_id"] == "2023-2024"
    with pytest.raises(ValueError, match="limit"):
        store.list_schedule_recovery_seasons(limit=26)


def test_schedule_recovery_quarantine_inventory_includes_stats_and_cursor():
    def handler(sql, params):
        assert "frontier.page_kind IN ('season', 'season_stats', 'schedule')" in sql
        assert "frontier.state = 'quarantined'" in sql
        assert 'AS historical_eligible' in sql
        assert 'NOT season.is_current' in sql
        assert "competition.gender = 'male'" in sql
        assert 'frontier.target_id > %s' in sql
        assert params[2:] == ('previous', 'previous', 25)
        return [{'target_id': 'parked', 'last_error_message': 'invalid_season'}], 1
    store = ControlStore('postgresql://test/db', connection_factory=FakeFactory(handler))
    assert store.list_schedule_recovery_quarantine(after_target_id='previous')[0]['target_id'] == 'parked'
    with pytest.raises(ValueError, match='limit'):
        store.list_schedule_recovery_quarantine(limit=26)


@pytest.mark.parametrize("inventory", ["seasons", "quarantine"])
@pytest.mark.parametrize("row", [
    {"competition_id": "1", "gender": "male", "name": "U21 League"},
    {"competition_id": "1", "gender": "male", "classification": "Youth"},
    {"competition_id": "1", "gender": "male", "metadata": {"source_section": "Under-19"}},
    {"competition_id": "850", "gender": "male", "name": "League"},
    {"competition_id": "9", "gender": "male", "name": "Premier League"},
])
def test_schedule_recovery_filters_adult_denominator_before_pagination(inventory, row):
    import re
    from scrapers.fbref.daily_report import adult_competition

    def handler(sql, params):
        assert "competition.competition_id <> ALL(%s)" in sql
        assert "competition.metadata ->> 'source_section') !~* %s" in sql
        assert sql.index("!~* %s") < sql.rindex("ORDER BY")
        excluded, pattern = params[:2]
        text = " ".join([row.get("name", ""), row.get("classification", ""),
                         row.get("metadata", {}).get("source_section", "")])
        admitted = row["competition_id"] not in excluded and not re.search(
            pattern.replace(r"\y", r"\b"), text, re.I,
        )
        assert bool(admitted) == adult_competition(row)
        return ([row] if admitted else []), int(bool(admitted))

    store = ControlStore("postgresql://test/db", connection_factory=FakeFactory(handler))
    rows = getattr(store, "list_schedule_recovery_" + inventory)(limit=1)
    assert bool(rows) == adult_competition(row)


def test_schedule_recovery_index_requires_successful_saved_raw():
    def handler(sql, params):
        assert "frontier.page_kind = 'competition_index'" in sql
        assert "attempt.status = 'succeeded'" in sql
        assert "attempt.raw_manifest_key IS NOT NULL" in sql
        assert "ORDER BY attempt.finished_at DESC, attempt.attempt_id DESC" in sql
        assert "LIMIT 1" in sql
        return [{"logical_refresh_id": "index", "content_hash": "hash"}], 1

    store = ControlStore("postgresql://test/db", connection_factory=FakeFactory(handler))
    assert store.latest_schedule_recovery_index()["logical_refresh_id"] == "index"


def test_schedule_recovery_parks_only_current_redirects_in_their_own_class():
    seen = []

    def handler(sql, params):
        seen.append((sql, params))
        assert "last_error_class = 'RedirectUnresolved'" in sql
        assert "state = 'quarantined', next_fetch_at = NULL" in sql
        assert "AND last_http_status IN (301, 308)" in sql
        assert "state IN ('queued', 'retry', 'fetched')" in sql
        assert "last_error_class = 'ScopeQuarantined')" in sql
        assert "'; awaiting #1933'" in sql
        assert params == (["a", "b"],)
        return [{"target_id": "a"}], 1

    store = ControlStore("postgresql://test/db", connection_factory=FakeFactory(handler))
    assert store.park_redirected_targets(["b", "a", "a"]) == 1
    assert store.park_redirected_targets([]) == 0
    assert len(seen) == 1


def test_schedule_recovery_parked_class_is_outside_reconcile_backfill_and_claim():
    # Pins the SQL fences the RedirectUnresolved parking relies on.
    import inspect as _inspect

    reconcile = _inspect.getsource(ControlStore.reconcile_frontier_scope)
    assert reconcile.count("AND frontier.last_error_class = 'ScopeQuarantined'") == 1
    assert "frontier.state <> 'quarantined'" in reconcile
    backfill = _inspect.getsource(ControlStore.list_backfill_seasons)
    assert "frontier.state IN ('queued', 'retry', 'fetched')" in backfill
    assert "AND frontier.last_error_class = 'ScopeQuarantined'" in backfill
    claim = _inspect.getsource(ControlStore.claim_targets)
    assert "quarantined" not in claim


def _scope_reconcile_probe(seen):
    def handler(sql, params):
        if "AS summary_scope_ready" in sql:
            return [{"summary_scope_ready": False}], 1
        seen.append((sql, params))
        if "SET state = 'queued'" in sql:
            return [{"target_id": "player:1"}], 1
        if "SET state = 'quarantined'" in sql:
            return [{"reason": "invalid_season"}], 1
        raise AssertionError(sql)

    return handler


def test_scope_reconciliation_targets_only_requested_frontier_rows():
    """#1958: the narrowed sweep keeps the shared rollup and both fences."""
    seen = []
    store = ControlStore(
        "postgresql://test/db", connection_factory=FakeFactory(_scope_reconcile_probe(seen)),
    )

    # Normalized, deduplicated and ordered like every other array parameter.
    assert store.reconcile_frontier_scope(target_ids=[" b ", "a", "b"]) == {
        "reopened": 1, "quarantined": 1, "invalid_season": 1, "total": 1,
    }

    reopen_sql, quarantine_sql = (sql for sql, _params in seen)
    assert [params for _sql, params in seen] == [
        (["a", "b"], "fbref", ["a", "b"]),
        (["a", "b"], "fbref", ["a", "b"]),
    ]
    for sql in (reopen_sql, quarantine_sql):
        assert sql.startswith(
            "WITH scope_candidates AS MATERIALIZED ( "
            "SELECT DISTINCT target_id FROM unnest(%s::text[]) AS target(target_id) ),"
        )
        assert "JOIN scope_candidates AS candidate ON candidate.target_id = frontier.target_id" in sql
        assert "JOIN scope_candidates AS candidate ON candidate.target_id = edge.child_target_id" in sql
        # scope_candidates narrows scope_rollup alone: without this filter every
        # other frontier row would read as unresolved_scope and be quarantined.
        assert sql.count("frontier.target_id = ANY(%s)") == 1
        assert (
            "AND frontier.page_kind <> 'competition_index'"
            " AND frontier.target_id = ANY(%s) )"
        ) in sql
    assert "AND frontier.last_error_class = 'ScopeQuarantined'" in reopen_sql
    assert "frontier.state NOT IN ('leased', 'dead')" in quarantine_sql


def test_scope_reconciliation_without_targets_keeps_the_full_frontier_sweep():
    seen = []
    store = ControlStore(
        "postgresql://test/db", connection_factory=FakeFactory(_scope_reconcile_probe(seen)),
    )

    store.reconcile_frontier_scope()

    full_cte = " ".join(_FRONTIER_SCOPE_CTE.split())
    assert [params for _sql, params in seen] == [("fbref",), ("fbref",)]
    for sql, _params in seen:
        assert sql.startswith(full_cte)
        assert "scope_candidates" not in sql
        assert "frontier.target_id = ANY(%s)" not in sql


def test_scope_reconciliation_with_empty_targets_runs_no_sql():
    def handler(sql, _params):
        raise AssertionError(sql)

    factory = FakeFactory(handler)
    store = ControlStore("postgresql://test/db", connection_factory=factory)

    assert store.reconcile_frontier_scope(target_ids=[]) == {
        "reopened": 0, "quarantined": 0, "total": 0,
    }
    assert factory.connections == []
    # A blank id is rejected, never widened into a full-frontier sweep.
    with pytest.raises(ValueError, match="target_id must not be empty"):
        store.reconcile_frontier_scope(target_ids=[" "])
    assert factory.connections == []


def test_history_campaign_counts_parked_redirect_as_done_not_remaining():
    from scrapers.fbref.history import HistoryCampaign

    executed = []

    def handler(sql, params):
        executed.append(sql)
        return [], 0

    store = ControlStore("postgresql://test/db", connection_factory=FakeFactory(handler))
    HistoryCampaign(store).reconcile()
    health = next(sql for sql in executed if "AS remaining" in sql)
    remaining = health[health.index("FILTER (WHERE"):health.index("AS remaining")]
    # Parked roots/children stop holding the season open or the year barrier;
    # root_seen still counts the parked season root.
    assert ("NOT (frontier.state = 'quarantined' "
            "AND frontier.last_error_class = 'RedirectUnresolved')") in remaining
    assert remaining.index("RedirectUnresolved") < remaining.index("frontier.state <> 'fetched'")
    assert "bool_or(frontier.page_kind='season'" in health


@pytest.mark.parametrize(("attempts", "hours"), [(1, 1), (2, 3), (3, 9), (4, 24), (12, 24)])
def test_incomplete_match_refetch_backs_off_inside_a_window(attempts, hours):
    """#2051 R2: no three-try cap; intervals grow, a 7-day window bounds them,
    and a parked or completed target opens a fresh window."""
    refresh = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        if "SELECT state, last_content_hash" in sql:
            return [{"state": "fetched", "last_content_hash": "a"}], 1
        if "SELECT logical_refresh_id, content_hash" in sql:
            return [{"logical_refresh_id": refresh, "content_hash": "a"}], 1
        if "INSERT INTO fbref_control.incomplete_match_refetch" in sql:
            captured["upsert"] = sql
            return [{"attempts": attempts}], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            captured["params"] = params
            return [], 1
        pytest.fail(sql)

    store = ControlStore("postgresql://unused/db", connection_factory=FakeFactory(handler))
    assert store.schedule_incomplete_match_refetch("match", content_hash="a", logical_refresh_id=refresh)
    assert captured["params"] == (hours, hours, "match")
    upsert = captured["upsert"]
    assert "retry.attempts < 3" not in upsert
    assert "retry.exhausted_at IS NOT NULL" in upsert
    assert "full_observed.status = 'succeeded'" in upsert
    assert "exhausted_at = NULL" in upsert


def test_migration_16_lifts_the_three_try_cap_and_adds_the_window():
    migration = next(m for m in MIGRATIONS if m.version == 16)
    sql = " ".join(" ".join(migration.statements).split())
    assert "DROP CONSTRAINT incomplete_match_refetch_attempts_check" in sql
    assert "CHECK (attempts >= 1)" in sql
    assert "ADD COLUMN window_started_at timestamptz NOT NULL DEFAULT clock_timestamp()" in sql
    assert "ADD COLUMN exhausted_at timestamptz" in sql


def test_incomplete_match_refetch_rearms_a_lost_refetch_of_the_same_raw():
    """#2051 R3: a replay of the same shell raw spends nothing while its
    refetch is armed, but re-arms one that was lost (target fetched)."""
    refresh = str(uuid.uuid4())
    captured = {}

    def handler(sql, params):
        if "SELECT state, last_content_hash" in sql:
            return [{"state": "fetched", "last_content_hash": "a"}], 1
        if "SELECT logical_refresh_id, content_hash" in sql:
            return [{"logical_refresh_id": refresh, "content_hash": "a"}], 1
        if "INSERT INTO fbref_control.incomplete_match_refetch" in sql:
            captured["upsert"] = sql
            return [{"attempts": 4}], 1
        if "UPDATE fbref_control.page_frontier" in sql:
            return [], 1
        pytest.fail(sql)

    store = ControlStore("postgresql://unused/db", connection_factory=FakeFactory(handler))
    assert store.schedule_incomplete_match_refetch("match", content_hash="a", logical_refresh_id=refresh)
    assert (
        "WHERE (retry.logical_refresh_id <> EXCLUDED.logical_refresh_id "
        "OR retry.exhausted_at IS NULL AND NOT EXISTS ( "
        "SELECT 1 FROM fbref_control.page_frontier AS armed "
        "WHERE armed.target_id = retry.target_id "
        "AND armed.state IN ('queued', 'retry')))"
    ) in captured["upsert"]


def test_control_store_default_connect_injects_bounded_connect_timeout(monkeypatch):
    import sys
    from types import SimpleNamespace

    calls = []

    def fake_connect(dsn, **kwargs):
        calls.append((dsn, kwargs))
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setitem(sys.modules, "psycopg2", SimpleNamespace(connect=fake_connect))

    store = ControlStore("postgresql://airflow:pw@postgres/airflow")
    store._connect()
    assert calls == [("postgresql://airflow:pw@postgres/airflow", {"connect_timeout": 10})]

    calls.clear()
    store_explicit = ControlStore(
        "postgresql://airflow:pw@postgres/airflow?connect_timeout=25"
    )
    store_explicit._connect()
    assert calls == [
        ("postgresql://airflow:pw@postgres/airflow?connect_timeout=25", {})
    ]


def test_summary_scope_cte_used_when_summary_is_complete_and_list_run_fetches_400():
    from scrapers.fbref.history import HistoryCampaign

    run_id = str(uuid.uuid4())
    seen = []

    def handler(sql, params):
        seen.append(sql)
        if "AS summary_scope_ready" in sql:
            return [{"summary_scope_ready": True}], 1
        if "SELECT * FROM fbref_control.crawl_run" in sql:
            return [{"run_id": run_id, "run_type": "backfill"}], 1
        if ") AS missing" in sql:
            return [{"count": 0}], 1
        return [], 0

    store = ControlStore(
        "postgresql://test/db", connection_factory=FakeFactory(handler)
    )
    store.reconcile_frontier_scope()
    store.get_run_summary(run_id)
    HistoryCampaign(store).reconcile()

    scope_queries = [sql for sql in seen if "scope_rollup" in sql or ", health AS (" in sql]
    assert len(scope_queries) == 5
    for sql in scope_queries:
        assert "FROM fbref_control.page_scope_summary AS summary" in sql
        assert "FROM fbref_control.frontier_provenance" not in sql

    assert store.list_run_fetches(run_id, limit=400) == []
    with pytest.raises(ValueError, match="between 1 and 400"):
        store.list_run_fetches(run_id, limit=401)


def test_wave2_reuse_connection_and_close_discard_on_rollback_error(monkeypatch):
    class TrackingConn:
        def __init__(self, idx, fail_rollback=False):
            self.idx = idx
            self.fail_rollback = fail_rollback
            self.closed = 0
            self.commits = 0
            self.rollbacks = 0

        def cursor(self, **_kwargs):
            return FakeCursor(lambda *_args: ([], 0))

        def commit(self):
            self.commits += 1

        def rollback(self):
            self.rollbacks += 1
            if self.fail_rollback:
                raise RuntimeError("broken socket")

        def close(self):
            self.closed += 1

    created = []

    def fake_connect(self):
        conn = TrackingConn(len(created), fail_rollback=(len(created) == 0))
        created.append(conn)
        return conn

    store = ControlStore("postgresql://test/db")
    monkeypatch.setattr(store, "_connect", lambda: fake_connect(store))

    with store.reuse_connection():
        with store._transaction() as cur:
            cur.execute("SELECT 1")
        with store._transaction() as cur:
            cur.execute("SELECT 2")
        assert len(created) == 1
        assert created[0].commits == 2
        assert created[0].closed == 0

        with pytest.raises(RuntimeError, match="tx fail"):
            with store._transaction():
                raise RuntimeError("tx fail")
        # Rollback failed, so the broken connection must be discarded.
        assert created[0].rollbacks == 1
        assert created[0].closed == 1

        with store._transaction() as cur:
            cur.execute("SELECT 3")
        assert len(created) == 2
        assert created[1].commits == 1
        assert created[1].closed == 0

    assert created[1].closed == 1
    store.close()


def test_wave2_record_dataset_manifest_batch_locks_and_checks_immutability():
    seen = []

    def handler(sql, params):
        seen.append((sql, params))
        if "FROM fbref_control.dataset_manifest" in sql and "FOR UPDATE" in sql:
            return [
                {
                    "target_id": "fbref:match:1",
                    "content_hash": "h1",
                    "parser_version": "v1",
                    "dataset": "typed:lineups",
                    "availability": "available",
                    "parse_status": "succeeded",
                    "persistence_status": "succeeded",
                    "validation_status": "succeeded",
                    "row_count": 22,
                    "manifest_key": None,
                }
            ], 1
        return [], 1

    factory = FakeFactory(handler)
    store = ControlStore("postgresql://test/db", connection_factory=factory)
    store.record_dataset_manifest_batch([])
    assert factory.connections == []

    # Invalid entry fails before opening any connection.
    with pytest.raises(ValueError, match="Unknown availability"):
        store.record_dataset_manifest_batch(
            [
                {
                    "target_id": "fbref:match:1",
                    "content_hash": "h1",
                    "parser_version": "v1",
                    "dataset": "typed:lineups",
                    "availability": "bogus",
                    "parse_status": "succeeded",
                    "persistence_status": "succeeded",
                    "validation_status": "succeeded",
                }
            ]
        )
    assert factory.connections == []

    # Identical completed row is skipped while new row is upserted in one tx.
    store.record_dataset_manifest_batch(
        [
            {
                "target_id": "fbref:match:1",
                "content_hash": "h1",
                "parser_version": "v1",
                "dataset": "typed:lineups",
                "availability": "available",
                "parse_status": "succeeded",
                "persistence_status": "succeeded",
                "validation_status": "succeeded",
                "row_count": 22,
            },
            {
                "target_id": "fbref:match:1",
                "content_hash": "h1",
                "parser_version": "v1",
                "dataset": "typed:match_events",
                "availability": "available",
                "parse_status": "succeeded",
                "persistence_status": "succeeded",
                "validation_status": "succeeded",
                "row_count": 5,
            },
        ]
    )
    assert len(factory.connections) == 1
    assert len(seen) == 2
    assert "FROM unnest" in seen[1][0]
    assert seen[1][1][3] == ["typed:match_events"]

    # Mutating a completed row fails closed with StateConflict.
    with pytest.raises(StateConflict, match="immutable"):
        store.record_dataset_manifest_batch(
            [
                {
                    "target_id": "fbref:match:1",
                    "content_hash": "h1",
                    "parser_version": "v1",
                    "dataset": "typed:lineups",
                    "availability": "available",
                    "parse_status": "succeeded",
                    "persistence_status": "succeeded",
                    "validation_status": "succeeded",
                    "row_count": 99,
                }
            ]
        )


def test_wave2_summary_rollup_fast_path_skips_frontier_provenance(monkeypatch):
    from scrapers.fbref.history import HistoryCampaign

    run_id = str(uuid.uuid4())
    seen = []

    def handler(sql, params):
        seen.append((sql, params))
        if "SELECT status, metadata FROM fbref_control.crawl_run" in sql:
            return [
                {
                    "status": "running",
                    "metadata": {
                        "history_campaign": "adult-men-2026-v1",
                        "history_seasons": [
                            {"competition_id": "9", "season_id": "2023-2024"}
                        ],
                    },
                }
            ], 1
        if "AS summary_scope_ready" in sql:
            return [{"summary_scope_ready": True, "summary_rollup_ready": True}], 1
        if "SELECT COALESCE(max(ordinal)" in sql:
            return [{"next_ordinal": 0}], 1
        return [], 0

    store = ControlStore("postgresql://test/db", connection_factory=FakeFactory(handler))
    monkeypatch.setattr(store, "_summary_rollup_ready", lambda *_args, **_kwargs: True)

    store.reconcile_frontier_scope()
    store.reconcile_frontier_scope(target_ids=["fbref:match:1"])
    store.normalize_current_enrichment()
    HistoryCampaign(store).reconcile()
    HistoryCampaign(store).reconcile(only_in_progress=True)
    store.create_due_run_cohort(run_id, page_kinds=("match",), refresh_policies=("historical_once",), limit=5)
    store.claim_targets(run_id, "worker-1", page_kinds=("match",), refresh_policies=("historical_once",), limit=5)

    canonical_joins = [sql for sql, _ in seen if "LEFT JOIN canonical_scope" in sql]
    assert len(canonical_joins) == 2
    for sql in canonical_joins:
        assert "WITH canonical_scope AS (" in sql
        assert "scope_frontier.source" in sql
    for sql, _params in seen:
        assert "frontier_provenance" not in sql
    assert any("page_scope_summary AS summary" in sql for sql, _ in seen)
    assert any("candidate_summary.scopes @> jsonb_build_array" in sql for sql, _ in seen)
    assert any("desired_filter" in sql for sql, _ in seen)


def test_wave2_replay_control_store_batches_manifest_with_translated_target():
    from scrapers.fbref.control.store import (
        _CursorBoundReplayControlStore,
        make_replay_control_target_id,
    )

    seen = []
    base = ControlStore("postgresql://test/db", connection_factory=FakeFactory(lambda *_: ([], 0)))
    cursor = FakeCursor(lambda sql, params: (seen.append((sql, params)), ([], 0))[1])
    replay_run_id = str(uuid.uuid4())
    replay_store = _CursorBoundReplayControlStore(
        base=base,
        cursor=cursor,
        replay_run_id=replay_run_id,
        source_run_id=str(uuid.uuid4()),
        mode="full",
        targets=[
            {
                "target_id": "fbref:match:abc",
                "logical_refresh_id": str(uuid.uuid4()),
                "content_hash": "h1",
                "parser_version": "v1",
                "typed_parser_version": "v1",
                "stateful_parser_version": "v1",
            }
        ],
    )
    replay_store.record_dataset_manifest_batch(
        [
            {
                "target_id": "fbref:match:abc",
                "content_hash": "h1",
                "parser_version": "v1",
                "dataset": "typed:match_meta",
                "availability": "available",
                "parse_status": "succeeded",
                "persistence_status": "succeeded",
                "validation_status": "succeeded",
                "row_count": 1,
            }
        ]
    )
    expected_replay_target = make_replay_control_target_id(replay_run_id, "fbref:match:abc")
    assert seen[0][1][0] == [expected_replay_target]
    assert seen[1][1][0] == [expected_replay_target]
