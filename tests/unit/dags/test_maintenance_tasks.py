"""
Unit tests for ``dags/utils/maintenance_tasks.py``.

Covers the small but load-bearing constants that drive the daily Iceberg
maintenance DAG. Without a delete-then-insert table in ``HIGH_CHURN_BRONZE``
it accumulates daily ``INSERT`` snapshots and old warehouse objects
indefinitely. The Apr 2026 incident footprint included old data and metadata;
current table data itself was much smaller. Tests below also cover bounded
compaction without issuing live DML.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest


@pytest.mark.unit
class TestHighChurnBronzeAllowlist:
    """Verify the daily-VACUUM allowlist contains every known
    delete-then-insert / replace-partitions table."""

    def test_allowlist_is_a_tuple(self):
        """HIGH_CHURN_BRONZE is declared as a tuple (immutable) so it
        can't be mutated at runtime by accident."""
        from utils.maintenance_tasks import HIGH_CHURN_BRONZE

        assert isinstance(HIGH_CHURN_BRONZE, tuple)
        # Sanity: at least the historically-known offenders are present.
        for table in (
            "whoscored_events",
            "whoscored_lineups",
            "whoscored_schedule",
            "whoscored_match_ingest_manifest",
            "fbref_match_events",
        ):
            assert table in HIGH_CHURN_BRONZE, (
                f"{table!r} disappeared from HIGH_CHURN_BRONZE — "
                "if intentional, update this test."
            )

    def test_allowlist_has_no_duplicates(self):
        """Defensive check: a misordered edit could land the same table
        twice. Trino EXECUTE expire_snapshots is idempotent, but we
        still want config to be clean."""
        from utils.maintenance_tasks import HIGH_CHURN_BRONZE

        assert len(set(HIGH_CHURN_BRONZE)) == len(HIGH_CHURN_BRONZE)

    def test_all_whoscored_v2_objects_receive_daily_maintenance(self):
        from scripts.whoscored_v2_object_contract import (
            BUSINESS_TABLES,
            MANIFEST_TABLES,
        )
        from utils.maintenance_tasks import WHOSCORED_HIGH_CHURN

        assert set(WHOSCORED_HIGH_CHURN) == (
            set(BUSINESS_TABLES)
            | set(MANIFEST_TABLES)
            | {"whoscored_backfill_dq_population"}
        )

    def test_frozen_dq_stage_receives_snapshot_and_orphan_maintenance(self):
        from utils.maintenance_tasks import (
            HIGH_CHURN_BRONZE,
            WHOSCORED_OPERATIONAL_HIGH_CHURN,
        )

        assert WHOSCORED_OPERATIONAL_HIGH_CHURN == ("whoscored_backfill_dq_population",)
        assert set(WHOSCORED_OPERATIONAL_HIGH_CHURN) <= set(HIGH_CHURN_BRONZE)

    def test_whoscored_has_longer_daily_rollback_window(self):
        from utils.maintenance_tasks import (
            DEFAULT_RETENTION,
            NON_WHOSCORED_HIGH_CHURN,
            OTHER_HIGH_CHURN_DAILY_RETENTION,
            WHOSCORED_DAILY_RETENTION,
            WHOSCORED_HIGH_CHURN,
        )

        assert WHOSCORED_DAILY_RETENTION == "14d"
        assert OTHER_HIGH_CHURN_DAILY_RETENTION == "3d"
        # The weekly all-table sweep must not truncate the 14d WhoScored
        # rollback window promised by the daily split maintenance.
        assert DEFAULT_RETENTION == "30d"
        assert set(NON_WHOSCORED_HIGH_CHURN).isdisjoint(WHOSCORED_HIGH_CHURN)

    def test_native_fotmob_contract_lists_native_writers_and_drained_legacy(self):
        """#930 native writers; the frozen legacy trio was drained in #1423."""
        from scrapers.fotmob.repository import TABLE_PARTITIONS
        from utils.maintenance_tasks import (
            FOTMOB_NATIVE_HIGH_CHURN,
            HIGH_CHURN_BRONZE,
        )

        assert set(FOTMOB_NATIVE_HIGH_CHURN) == set(TABLE_PARTITIONS)
        assert set(FOTMOB_NATIVE_HIGH_CHURN) <= set(HIGH_CHURN_BRONZE)

        # #1423 / #2708 legacy drains: retired/frozen soccerdata ESPN and legacy
        # FotMob tables must stay out of the daily HIGH_CHURN_BRONZE allowlist.
        for table in (
            "fotmob_match_details",
            "fotmob_player_details",
            "fotmob_player_stats",
            "espn_lineup",
            "espn_matchsheet",
        ):
            assert table not in HIGH_CHURN_BRONZE, (
                f"{table!r} was retired from daily maintenance and must stay out of HIGH_CHURN_BRONZE."
            )
        # Other sources keep their own frozen tables until their own drains.
        for table in (
            "sofascore_player_ratings",
        ):
            assert table in HIGH_CHURN_BRONZE, (
                f"{table!r} must remain until its own explicit legacy drain."
            )

    def test_all_active_fbref_bronze_tables_receive_daily_maintenance(self):
        from utils.maintenance_tasks import (
            HIGH_CHURN_BRONZE,
            NON_WHOSCORED_HIGH_CHURN,
        )

        active_fbref_tables = (
            "fbref_schedule",
            "fbref_page_manifest",
            "fbref_table_inventory",
            "fbref_table_cells",
            "fbref_dataset_availability",
            "fbref_match_events",
            "fbref_match_player_stats",
            "fbref_match_team_stats",
            "fbref_match_managers",
            "fbref_match_officials",
            "fbref_match_keeper_stats",
            "fbref_lineups",
            "fbref_match_meta",
            "fbref_squad_roster",
            "fbref_standings",
            "fbref_player_stats",
            "fbref_team_stats",
            "fbref_player_shooting",
            "fbref_team_shooting",
            "fbref_player_playingtime",
            "fbref_team_playingtime",
            "fbref_player_misc",
            "fbref_team_misc",
            "fbref_keeper_keeper",
            "fbref_target_scope",
        )
        assert set(active_fbref_tables) <= set(HIGH_CHURN_BRONZE)
        assert set(active_fbref_tables) <= set(NON_WHOSCORED_HIGH_CHURN)


@pytest.mark.unit
class TestSessionMinRetention:
    """#266: the daily DAG asks for '3d', shorter than Trino's 7d default
    floor. The per-session override must be strictly shorter than any
    threshold the module uses, or every expire is rejected and the sweep
    no-ops silently."""

    def test_session_floor_below_daily_threshold(self):
        from utils.maintenance_tasks import SESSION_MIN_RETENTION

        # '1h' parsed crudely: must be sub-day so it clears the 3d daily ask.
        assert SESSION_MIN_RETENTION.endswith(("h", "m", "s")), (
            "SESSION_MIN_RETENTION must be sub-day (e.g. '1h') so the "
            "daily '3d' threshold is honored."
        )


@pytest.mark.unit
class TestSofaScoreCaptureManifestMaintenance:
    class Connection:
        def __init__(self, *, fail_on: str | None = None):
            self.fail_on = fail_on
            self.executed: list[str] = []
            self.cursors = []
            self.closed = False
            self.snapshot_counts = iter((9, 1))
            self.file_stats = iter(((12, 4096), (2, 1024)))

        def cursor(self):
            connection = self

            class Cursor:
                description = []

                def __init__(self):
                    self.sql = ""
                    self.closed = False

                def execute(self, sql):
                    self.sql = sql
                    connection.executed.append(sql)
                    if connection.fail_on and connection.fail_on in sql:
                        raise RuntimeError("procedure failed")

                def fetchall(self):
                    if "$snapshots" in self.sql:
                        return [(next(connection.snapshot_counts),)]
                    if "$files" in self.sql:
                        return [next(connection.file_stats)]
                    if self.sql.startswith("SELECT count(*)"):
                        return [(104,)]
                    return []

                def close(self):
                    self.closed = True

            cursor = Cursor()
            self.cursors.append(cursor)
            return cursor

        def close(self):
            self.closed = True

    def test_full_optimize_then_expire_with_before_after_stats(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        conn = self.Connection()
        monkeypatch.setattr(maintenance, "_get_trino_connection", lambda: conn)

        result = maintenance.maintain_sofascore_capture_manifest()

        assert result["before"] == {
            "row_count": 104,
            "snapshot_count": 9,
            "live_data_file_count": 12,
            "live_data_file_bytes": 4096,
        }
        assert result["after"] == {
            "row_count": 104,
            "snapshot_count": 1,
            "live_data_file_count": 2,
            "live_data_file_bytes": 1024,
        }
        assert conn.executed == [
            'SELECT count(*) FROM iceberg."ops"."sofascore_capture_manifest"',
            'SELECT count(*) FROM iceberg."ops"."sofascore_capture_manifest$snapshots"',
            "SELECT count_if(content = 0), "
            "coalesce(sum(IF(content = 0, file_size_in_bytes, 0)), 0) "
            'FROM iceberg."ops"."sofascore_capture_manifest$files"',
            'ALTER TABLE iceberg."ops"."sofascore_capture_manifest" EXECUTE optimize',
            'ALTER TABLE iceberg."ops"."sofascore_capture_manifest" '
            "EXECUTE expire_snapshots(retention_threshold => '7d')",
            'SELECT count(*) FROM iceberg."ops"."sofascore_capture_manifest"',
            'SELECT count(*) FROM iceberg."ops"."sofascore_capture_manifest$snapshots"',
            "SELECT count_if(content = 0), "
            "coalesce(sum(IF(content = 0, file_size_in_bytes, 0)), 0) "
            'FROM iceberg."ops"."sofascore_capture_manifest$files"',
        ]
        assert all("EXECUTE remove_orphan_files" not in sql for sql in conn.executed)
        assert conn.closed is True
        assert all(cursor.closed for cursor in conn.cursors)

    def test_procedure_error_propagates_and_connection_closes(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        conn = self.Connection(fail_on="EXECUTE optimize")
        monkeypatch.setattr(maintenance, "_get_trino_connection", lambda: conn)

        with pytest.raises(RuntimeError, match="procedure failed"):
            maintenance.maintain_sofascore_capture_manifest()

        assert conn.closed is True
        assert all(cursor.closed for cursor in conn.cursors)
        assert not any("expire_snapshots" in sql for sql in conn.executed)
        assert not any("remove_orphan_files" in sql for sql in conn.executed)

    def test_retention_is_validated_before_connecting(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(
            maintenance,
            "_get_trino_connection",
            lambda: pytest.fail("invalid retention must not connect"),
        )
        with pytest.raises(ValueError, match="positive Trino duration"):
            maintenance.maintain_sofascore_capture_manifest("7d'); DROP TABLE x; --")


@pytest.mark.unit
class TestFrozenDQLogicalRetention:
    def test_scheduled_cleanup_is_bounded_and_closes_connection(self, monkeypatch):
        from dags.scripts import whoscored_frozen_dq
        import utils.maintenance_tasks as maintenance

        calls: list[dict] = []

        class Cursor:
            closed = False

            def close(self):
                self.closed = True

        class Connection:
            def __init__(self):
                self.closed = False
                self.cur = Cursor()

            def cursor(self):
                return self.cur

            def close(self):
                self.closed = True

        conn = Connection()
        monkeypatch.setattr(maintenance, "_connect", lambda: conn)
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: [whoscored_frozen_dq.DQ_STAGE_TABLE],
        )

        def _cleanup(_cur, **kwargs):
            calls.append(kwargs)
            return 7

        monkeypatch.setattr(
            whoscored_frozen_dq,
            "cleanup_staged_frozen_populations",
            _cleanup,
        )

        result = maintenance.cleanup_whoscored_dq_stage_partitions()

        assert result == {
            "status": "success",
            "retention_days": whoscored_frozen_dq.DQ_STAGE_RETENTION_DAYS,
            "partitions_deleted": 7,
        }
        assert calls == [
            {"retention_days": whoscored_frozen_dq.DQ_STAGE_RETENTION_DAYS}
        ]
        assert conn.cur.closed is True
        assert conn.closed is True

    def test_scheduled_cleanup_skips_an_absent_stage_table(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        class Connection:
            closed = False

            def close(self):
                self.closed = True

        conn = Connection()
        monkeypatch.setattr(maintenance, "_connect", lambda: conn)
        monkeypatch.setattr(maintenance, "_list_tables", lambda _conn, _schema: [])

        result = maintenance.cleanup_whoscored_dq_stage_partitions()

        assert result == {
            "status": "skipped",
            "reason": "stage_table_missing",
            "partitions_deleted": 0,
        }
        assert conn.closed is True

    def test_scheduled_cleanup_fails_closed_and_releases_resources(self, monkeypatch):
        from dags.scripts import whoscored_frozen_dq
        import utils.maintenance_tasks as maintenance

        class Cursor:
            closed = False

            def close(self):
                self.closed = True

        class Connection:
            def __init__(self):
                self.closed = False
                self.cur = Cursor()

            def cursor(self):
                return self.cur

            def close(self):
                self.closed = True

        conn = Connection()
        monkeypatch.setattr(maintenance, "_connect", lambda: conn)
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: [whoscored_frozen_dq.DQ_STAGE_TABLE],
        )
        monkeypatch.setattr(
            whoscored_frozen_dq,
            "cleanup_staged_frozen_populations",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(
                RuntimeError("cleanup failed")
            ),
        )

        with pytest.raises(RuntimeError, match="cleanup failed"):
            maintenance.cleanup_whoscored_dq_stage_partitions()

        assert conn.cur.closed is True
        assert conn.closed is True


class _MetadataCursor:
    def __init__(self, connection):
        self.connection = connection
        self.description = None

    def execute(self, sql):
        self.connection.statements.append(sql)

    def fetchall(self):
        return list(self.connection.rows)

    def close(self):
        self.connection.closed_cursors += 1


class _MetadataConnection:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.statements: list[str] = []
        self.closed_cursors = 0
        self.closed = False

    def cursor(self):
        return _MetadataCursor(self)

    def close(self):
        self.closed = True


def _candidate_probe_result(maintenance, table: str, *, skipped: int = 0):
    return maintenance._CompactionProbeResult(
        (
            (f"s3://bucket/{table}/a.parquet", 10),
            (f"s3://bucket/{table}/b.parquet", 20),
        ),
        skipped,
    )


@pytest.mark.unit
class TestBoundedLiveFileCompaction:
    def test_candidate_probe_is_exact_deterministic_and_sql_bounded(self):
        import utils.maintenance_tasks as maintenance

        conn = _MetadataConnection(
            [
                ("s3://bucket/a.parquet", 10, 3),
                ("s3://bucket/b.parquet", 20, 3),
            ]
        )

        probe = maintenance._compaction_candidates(
            conn,
            schema="bronze",
            table="whoscored_events",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        )

        assert probe == maintenance._CompactionProbeResult(
            (
                ("s3://bucket/a.parquet", 10),
                ("s3://bucket/b.parquet", 20),
            ),
            3,
        )
        assert conn.closed_cursors == 1
        sql = " ".join(conn.statements[0].split())
        assert '"whoscored_events$files"' in sql
        assert "$partitions" not in sql
        assert "partition_inventory AS" in sql
        assert "count_if(content IS DISTINCT FROM 0) AS delete_files_count" in sql
        assert "small_data_files_count >= 2" in sql
        assert "delete_files_count = 0" in sql
        assert "ORDER BY partition" in sql
        assert "IS NOT DISTINCT FROM" in sql
        assert f"LIMIT {maintenance.COMPACTION_DISCOVERY_MAX_FILES}" in sql
        assert "row_number() OVER (ORDER BY file_path)" in sql
        assert "sum(file_size_in_bytes) OVER" in sql
        assert f"file_rank <= {maintenance.COMPACTION_MAX_FILES_PER_TABLE}" in sql
        assert (
            f"running_bytes <= {maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE}"
            in sql
        )
        assert "AS skipped_delete_partitions" in sql
        assert "WHERE NOT EXISTS (SELECT 1 FROM selected_files)" in sql

    def test_mixed_and_singleton_delete_partitions_are_skipped_by_contract(self):
        import utils.maintenance_tasks as maintenance

        conn = _MetadataConnection([(None, None, 2)])

        probe = maintenance._compaction_candidates(
            conn,
            schema="bronze",
            table="mixed_delete_table",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        )

        assert probe.candidates == ()
        assert probe.skipped_delete_partitions == 2
        sql = " ".join(conn.statements[0].split())
        # The inventory excludes both a mixed partition and a singleton data
        # file with an attached delete before exact paths can reach OPTIMIZE.
        assert "count_if(content IS DISTINCT FROM 0)" in sql
        assert "small_data_files_count >= 2" in sql
        assert "delete_files_count = 0" in sql
        assert (
            maintenance.COMPACTION_DELETE_FILE_POLICY
            == "skip_partitions_with_live_delete_files"
        )

    @pytest.mark.parametrize(
        "rows, message",
        [
            (
                [(f"s3://bucket/{index}.parquet", 1, 0) for index in range(65)],
                "exceeded its SQL bounds",
            ),
            (
                [
                    ("s3://bucket/a.parquet", 300 * 1024 * 1024, 0),
                    ("s3://bucket/b.parquet", 300 * 1024 * 1024, 0),
                ],
                "file size is invalid",
            ),
        ],
    )
    def test_candidate_probe_revalidates_metadata_bounds(self, rows, message):
        import utils.maintenance_tasks as maintenance

        with pytest.raises(RuntimeError, match=message):
            maintenance._compaction_candidates(
                _MetadataConnection(rows),
                schema="bronze",
                table="events",
                max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
            )

    def test_optimize_uses_only_injection_safe_exact_paths(self):
        import utils.maintenance_tasks as maintenance

        dangerous = "s3://bucket/a'); DROP TABLE bronze.events; --.parquet"
        conn = _MetadataConnection()

        maintenance._compact_exact_files(
            conn,
            schema='bro"nze',
            table='eve"nts',
            candidates=((dangerous, 10), ("s3://bucket/safe.parquet", 20)),
        )

        sql = conn.statements[0]
        assert 'ALTER TABLE iceberg."bro""nze"."eve""nts"' in sql
        assert 'WHERE "$path" IN (' in sql
        assert "a''); DROP TABLE bronze.events; --.parquet'" in sql
        assert "EXECUTE optimize(file_size_threshold => '64MB')" in sql

    @pytest.mark.parametrize(
        "candidates, message",
        [
            ((("s3://bucket/a.parquet", 1),), "count is outside"),
            (
                (
                    ("s3://bucket/a.parquet", 1),
                    ("s3://bucket/a.parquet", 1),
                ),
                "candidates are invalid",
            ),
            (
                (
                    ("s3://bucket/a\n.parquet", 1),
                    ("s3://bucket/b.parquet", 1),
                ),
                "control character",
            ),
            (
                (
                    ("s3://bucket/a.parquet", 100 * 1024 * 1024),
                    ("s3://bucket/b.parquet", 100 * 1024 * 1024),
                ),
                "candidates are invalid",
            ),
            (
                tuple(
                    (f"s3://bucket/{index}.parquet", 60 * 1024 * 1024)
                    for index in range(9)
                ),
                "input exceeds its per-table bound",
            ),
            (
                tuple((f"s3://bucket/{index}.parquet", 1) for index in range(65)),
                "count is outside",
            ),
        ],
    )
    def test_optimize_rejects_invalid_exact_path_sets(self, candidates, message):
        import utils.maintenance_tasks as maintenance

        with pytest.raises(RuntimeError, match=message):
            maintenance._compact_exact_files(
                _MetadataConnection(),
                schema="bronze",
                table="events",
                candidates=candidates,
            )

    def test_rotation_covers_eight_perpetual_candidates_in_two_runs(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        tables = [f"table_{index}" for index in range(8)]
        compacted_by_run: list[list[str]] = []
        retained_by_run: list[list[str]] = []

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(maintenance, "_list_tables", lambda _conn, _schema: tables)
        monkeypatch.setattr(
            maintenance,
            "_compaction_candidates",
            lambda _conn, *, table, **_kwargs: _candidate_probe_result(
                maintenance, table, skipped=1
            ),
        )

        current_compacted: list[str] = []
        current_retained: list[str] = []

        def _compact(_conn, *, table, **_kwargs):
            current_compacted.append(table)
            return {
                "rewritten_data_files_count": 2,
                "added_data_files_count": 1,
                "removed_delete_files_count": 0,
            }

        def _retain(_conn, fq, _retention):
            current_retained.append(fq)
            return {"scanned_files_count": 2, "deleted_files_count": 1}

        monkeypatch.setattr(maintenance, "_compact_exact_files", _compact)
        monkeypatch.setattr(maintenance, "_maintain_one", _retain)

        results = []
        for rotation in (0, 1):
            current_compacted = []
            current_retained = []
            results.append(
                maintenance.maintain_iceberg_tables(
                    schemas=("bronze",),
                    compact_live_files=True,
                    compaction_rotation=rotation,
                )
            )
            compacted_by_run.append(current_compacted)
            retained_by_run.append(current_retained)

        assert compacted_by_run == [tables[:4], tables[4:]]
        assert set(compacted_by_run[0] + compacted_by_run[1]) == set(tables)
        assert all(len(retained) == len(tables) for retained in retained_by_run)
        assert all(
            result["compaction_tables_selected"]
            <= maintenance.COMPACTION_MAX_TABLES_PER_RUN
            for result in results
        )
        assert all(
            result["compaction_input_bytes_selected"]
            <= maintenance.COMPACTION_MAX_INPUT_BYTES_PER_RUN
            for result in results
        )
        assert results[0]["compaction_rewritten_data_files"] == 8
        assert results[0]["retention_tables_succeeded"] == len(tables)
        assert results[0]["compaction_delete_partitions_skipped"] == len(tables)
        assert results[0]["compaction_delete_file_policy"] == (
            "skip_partitions_with_live_delete_files"
        )

    def test_compaction_failure_is_reported_once_and_retention_continues(
        self, monkeypatch
    ):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: ["broken", "healthy"],
        )
        monkeypatch.setattr(
            maintenance,
            "_compaction_candidates",
            lambda _conn, *, table, **_kwargs: _candidate_probe_result(
                maintenance, table
            ),
        )

        def _compact(_conn, *, table, **_kwargs):
            if table == "broken":
                raise RuntimeError("optimize failed")
            return {}

        retained: list[str] = []

        def _retain(_conn, fq, _retention):
            retained.append(fq)
            return {}

        monkeypatch.setattr(maintenance, "_compact_exact_files", _compact)
        monkeypatch.setattr(maintenance, "_maintain_one", _retain)

        result = maintenance.maintain_iceberg_tables(
            schemas=("bronze",),
            compact_live_files=True,
            compaction_rotation=0,
        )

        assert retained == [
            'iceberg."bronze"."broken"',
            'iceberg."bronze"."healthy"',
        ]
        assert result["retention_tables_succeeded"] == 2
        assert result["compaction_tables_succeeded"] == 1
        assert len(result["failures"]) == 1
        assert result["failures"][0][0] == "iceberg.bronze.broken"
        assert "compaction: optimize failed" in result["failures"][0][1]

    def test_multiple_stage_errors_collapse_to_one_failure_per_table(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: ["broken", "healthy"],
        )

        def _probe(_conn, *, table, **_kwargs):
            if table == "broken":
                raise RuntimeError("metadata failed")
            return maintenance._CompactionProbeResult((), 0)

        def _retain(_conn, fq, _retention):
            if fq.endswith('"broken"'):
                raise RuntimeError("retention failed")
            return {}

        monkeypatch.setattr(maintenance, "_compaction_candidates", _probe)
        monkeypatch.setattr(maintenance, "_maintain_one", _retain)

        result = maintenance.maintain_iceberg_tables(
            schemas=("bronze",),
            compact_live_files=True,
            compaction_rotation=0,
        )

        assert result["retention_tables_succeeded"] == 1
        assert len(result["failures"]) == 1
        assert "compaction_probe: metadata failed" in result["failures"][0][1]
        assert "retention: retention failed" in result["failures"][0][1]

    def test_successful_compaction_cannot_mask_systemic_retention_failure(
        self, monkeypatch
    ):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: ["first", "second"],
        )
        monkeypatch.setattr(
            maintenance,
            "_compaction_candidates",
            lambda _conn, *, table, **_kwargs: _candidate_probe_result(
                maintenance, table
            ),
        )
        monkeypatch.setattr(
            maintenance, "_compact_exact_files", lambda *_args, **_kwargs: {}
        )
        retention_calls: list[str] = []

        def _retain(_conn, fq, _retention):
            retention_calls.append(fq)
            raise RuntimeError(f"cannot retain {fq}")

        monkeypatch.setattr(maintenance, "_maintain_one", _retain)

        with pytest.raises(
            RuntimeError,
            match="Iceberg maintenance failed on all 2 tables",
        ):
            maintenance.maintain_iceberg_tables(
                schemas=("bronze",),
                compact_live_files=True,
                compaction_rotation=0,
            )

        assert len(retention_calls) == 2

    def test_skips_ephemeral_staging_tables_when_unfiltered(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: [
                "espn_match",
                "espn_match__stg_abc123",
                "fbref_table_cells__stg_batch_1_c",
                "whoscored_player_stage_stats",
            ],
        )
        probed: list[str] = []
        retained: list[str] = []

        def _probe(_conn, *, table, **_kwargs):
            probed.append(table)
            return maintenance._CompactionProbeResult((), 0)

        def _retain(_conn, fq, _retention):
            retained.append(fq)
            return {}

        monkeypatch.setattr(maintenance, "_compaction_candidates", _probe)
        monkeypatch.setattr(maintenance, "_maintain_one", _retain)

        result = maintenance.maintain_iceberg_tables(
            schemas=("bronze",),
            compact_live_files=True,
            compaction_rotation=0,
        )

        assert probed == ["espn_match", "whoscored_player_stage_stats"]
        assert retained == [
            'iceberg."bronze"."espn_match"',
            'iceberg."bronze"."whoscored_player_stage_stats"',
        ]
        assert result["tables_processed"] == 2
        assert result["failures"] == []


@pytest.mark.unit
class TestFBrefGenericStageJanitor:
    REFRESH = "cb02b6ce-aab7-4c9a-85d0-1292a49e03a2"
    STAGE = (
        "fbref_table_cells__stg_"
        "lr_cb02b6ceaab74c9a85d01292a49e03a2_c"
    )
    LEGACY_STAGE = (
        "fbref_table_cells__stg_"
        "cb02b6ce_aab7_4c9a_85d0_1292a49e03a2_deadbeefcafe_c"
    )
    NOW = datetime(2026, 7, 15, 12, tzinfo=timezone.utc)

    @staticmethod
    def _owner(**updates):
        return {
            "run_id": "8ca16a99-4039-44a6-a47d-206037f11e70",
            "run_status": "succeeded",
            "active_fetch_lease": False,
            "active_budget_reservation": False,
            "active_observation_processing": False,
            **updates,
        }

    @staticmethod
    def _run(run_id):
        return {"run_id": run_id, "status": "succeeded"}

    def _wire(
        self,
        monkeypatch,
        stages,
        *,
        age_hours=48,
        delta=0,
        run_ids=None,
        null_owner_rows=0,
    ):
        import utils.maintenance_tasks as maintenance

        resolved_run_ids = tuple(
            run_ids if run_ids is not None else (self._owner()["run_id"],)
        )
        stage_rows = len(resolved_run_ids) + int(null_owner_rows)

        monkeypatch.setattr(maintenance, "_list_tables", lambda *_args: stages)
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_created_at",
            lambda *_args: self.NOW - timedelta(hours=age_hours),
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_owner_evidence",
            lambda *_args, **_kwargs: {
                "row_count": stage_rows,
                "null_owner_rows": int(null_owner_rows),
                "run_ids": resolved_run_ids,
            },
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_semantic_delta",
            lambda *_args: delta,
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_row_count",
            lambda *_args: stage_rows,
        )
        return maintenance

    @pytest.mark.parametrize("stage", [STAGE, LEGACY_STAGE])
    def test_audit_marks_only_attributable_redundant_terminal_stage_eligible(
        self, monkeypatch, stage
    ):
        maintenance = self._wire(monkeypatch, [stage])

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda refresh: self._owner()
            if refresh == self.REFRESH
            else None,
            run_lookup=self._run,
            apply=False,
            now=self.NOW,
        )

        assert result["eligible_count"] == 1
        assert result["decisions"][0]["reason"] == "redundant_terminal"

    def test_empty_validated_stage_is_eligible_from_decoded_control_owner(
        self, monkeypatch
    ):
        maintenance = self._wire(monkeypatch, [self.STAGE], run_ids=())

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=self._run,
            apply=False,
            now=self.NOW,
        )

        assert result["eligible_count"] == 1
        assert result["decisions"][0]["stage_run_ids"] == []

    def test_age_uses_latest_stage_snapshot(self):
        import utils.maintenance_tasks as maintenance

        class Cursor:
            def execute(self, sql):
                self.sql = sql

            def fetchall(self):
                return [(self.timestamp,)]

            def close(self):
                pass

        cursor = Cursor()
        cursor.timestamp = self.NOW
        connection = type("Connection", (), {"cursor": lambda _self: cursor})()

        assert maintenance._fbref_stage_created_at(
            connection, self.STAGE
        ) == self.NOW
        assert "max(committed_at)" in cursor.sql

    def test_semantic_diff_excludes_operational_lineage_columns(self):
        import utils.maintenance_tasks as maintenance

        class Cursor:
            def execute(self, sql):
                self.sql = sql

            def fetchall(self):
                return [(0,)]

            def close(self):
                pass

        cursor = Cursor()
        connection = type("Connection", (), {"cursor": lambda _self: cursor})()

        assert maintenance._fbref_stage_semantic_delta(
            connection, self.STAGE, "fbref_table_cells"
        ) == 0
        assert "EXCEPT" in cursor.sql
        assert '"content_hash"' in cursor.sql
        assert '"run_id"' not in cursor.sql
        assert '"persisted_at"' not in cursor.sql

    def test_owner_evidence_counts_null_rows_and_has_no_unchecked_limit(self):
        import utils.maintenance_tasks as maintenance

        run_id = self._owner()["run_id"]

        class Cursor:
            def execute(self, sql):
                self.sql = sql

            def fetchall(self):
                return [(None, 2), (run_id, 4)]

            def close(self):
                pass

        cursor = Cursor()
        connection = type("Connection", (), {"cursor": lambda _self: cursor})()

        evidence = maintenance._fbref_stage_owner_evidence(
            connection, self.STAGE
        )

        assert evidence == {
            "row_count": 6,
            "null_owner_rows": 2,
            "run_ids": (run_id,),
        }
        assert "GROUP BY" in cursor.sql
        assert "LIMIT" not in cursor.sql

    def test_apply_rechecks_and_drops_exact_allowlisted_stage(
        self, monkeypatch
    ):
        maintenance = self._wire(monkeypatch, [self.STAGE])
        dropped = []
        monkeypatch.setattr(
            maintenance, "_drop_fbref_stage", lambda _conn, table: dropped.append(table)
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=self._run,
            before_drop=lambda _stage, _refresh: None,
            apply=True,
            now=self.NOW,
        )

        assert dropped == [self.STAGE]
        assert result["dropped_count"] == 1

    @pytest.mark.parametrize(
        ("stage", "age", "owner", "delta", "reason"),
        [
            (
                "fbref_table_cells__stg_not_an_owner_c",
                48,
                None,
                0,
                "unrecognized_generic_stage",
            ),
            (STAGE, 2, None, 0, "younger_than_min_age"),
            (STAGE, 48, {"missing": True}, 0, "unknown_control_owner"),
            (
                STAGE,
                48,
                {"run_status": "running"},
                0,
                "owner_run_not_terminal",
            ),
            (
                STAGE,
                48,
                {"active_observation_processing": True},
                0,
                "active_control_state",
            ),
            (STAGE, 48, {}, 7, "semantic_delta_present"),
        ],
    )
    def test_protection_rules_fail_closed(
        self, monkeypatch, stage, age, owner, delta, reason
    ):
        merged_owner = (
            None
            if owner is None or owner.get("missing")
            else self._owner(**owner)
        )
        maintenance = self._wire(
            monkeypatch, [stage], age_hours=age, delta=delta
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: merged_owner,
            run_lookup=self._run,
            before_drop=lambda _stage, _refresh: None,
            apply=True,
            now=self.NOW,
        )

        assert result["protected_count"] == 1
        assert result["decisions"][0]["reason"] == reason
        assert result["attention_required_count"] == (
            0
            if reason in {"younger_than_min_age", "active_control_state"}
            else 1
        )

    def test_replay_processing_run_is_validated_independently_from_source_owner(
        self, monkeypatch
    ):
        replay_run = "e42eeb80-0aa9-42b4-ad0f-ea334698884c"
        maintenance = self._wire(
            monkeypatch, [self.STAGE], run_ids=(replay_run,)
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=lambda run_id: {
                "run_id": run_id,
                "status": "succeeded",
            },
            apply=False,
            now=self.NOW,
        )

        assert result["eligible_count"] == 1
        decision = result["decisions"][0]
        assert decision["owner_run_id"] == self._owner()["run_id"]
        assert decision["stage_run_ids"] == [replay_run]
        assert decision["processing_runs"][0]["terminal"] is True

    def test_nonterminal_replay_processing_run_is_protected(
        self, monkeypatch
    ):
        replay_run = "e42eeb80-0aa9-42b4-ad0f-ea334698884c"
        maintenance = self._wire(
            monkeypatch, [self.STAGE], run_ids=(replay_run,)
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=lambda run_id: {"run_id": run_id, "status": "running"},
            apply=False,
            now=self.NOW,
        )

        assert result["protected_count"] == 1
        assert result["decisions"][0]["reason"] == (
            "processing_run_not_terminal"
        )

    def test_nonempty_stage_with_null_processing_owner_is_protected(
        self, monkeypatch
    ):
        maintenance = self._wire(
            monkeypatch,
            [self.STAGE],
            run_ids=(),
            null_owner_rows=2,
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=self._run,
            before_drop=lambda *_args: pytest.fail(
                "unattributed nonempty stage must never be dropped"
            ),
            apply=True,
            now=self.NOW,
        )

        assert result["protected_count"] == 1
        decision = result["decisions"][0]
        assert decision["stage_row_count"] == 2
        assert decision["null_processing_owner_rows"] == 2
        assert decision["reason"] == "processing_owner_missing"
        assert result["attention_required_count"] == 1

    def test_typed_stage_is_reported_with_recovery_evidence_and_never_dropped(
        self, monkeypatch
    ):
        import utils.maintenance_tasks as maintenance

        typed = (
            "fbref_match_events__stg_"
            "fbref_0123456789abcdef_deadbeefcafe"
        )
        replay_run = "e42eeb80-0aa9-42b4-ad0f-ea334698884c"
        monkeypatch.setattr(maintenance, "_list_tables", lambda *_args: [typed])
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_created_at",
            lambda *_args: self.NOW - timedelta(hours=48),
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_owner_evidence",
            lambda *_args, **_kwargs: {
                "row_count": 7,
                "null_owner_rows": 0,
                "run_ids": (replay_run,),
            },
        )
        monkeypatch.setattr(
            maintenance, "_fbref_stage_row_count", lambda *_args: 7
        )
        dropped = []
        monkeypatch.setattr(
            maintenance,
            "_drop_fbref_stage",
            lambda _conn, table: dropped.append(table),
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: None,
            run_lookup=self._run,
            before_drop=lambda _stage, _refresh: pytest.fail(
                "typed stage must not enter destructive path"
            ),
            apply=True,
            now=self.NOW,
        )

        assert dropped == []
        assert result["protected_count"] == 1
        decision = result["decisions"][0]
        assert decision["stage_family"] == "typed"
        assert decision["live_table"] == "fbref_match_events"
        assert decision["stage_run_ids"] == [replay_run]
        assert decision["stage_row_count"] == 7
        assert decision["reason"] == "typed_stage_requires_recovery_review"
        assert result["attention_required_count"] == 1

    def test_publication_and_unknown_stages_are_inventoried_fail_closed(
        self, monkeypatch
    ):
        import utils.maintenance_tasks as maintenance

        scope_stage = (
            "fbref_target_scope__stg_scope_"
            "8ca16a99403944a6a47d206037f11e70"
        )
        unknown_stage = "fbref_future_writer__stg_unattributed_deadbeef"
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda *_args: [scope_stage, unknown_stage],
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_created_at",
            lambda *_args: self.NOW - timedelta(hours=48),
        )
        monkeypatch.setattr(
            maintenance, "_fbref_stage_row_count", lambda *_args: 3
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_owner_evidence",
            lambda *_args, **_kwargs: {
                "row_count": 3,
                "null_owner_rows": 0,
                "run_ids": (self._owner()["run_id"],),
            },
        )

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: None,
            run_lookup=self._run,
            apply=False,
            now=self.NOW,
        )

        decisions = {item["stage"]: item for item in result["decisions"]}
        assert decisions[scope_stage]["stage_family"] == "publication_scope"
        assert decisions[scope_stage]["reason"] == (
            "publication_scope_stage_requires_recovery_review"
        )
        assert decisions[unknown_stage]["stage_family"] == "unknown"
        assert decisions[unknown_stage]["reason"] == "unsupported_fbref_stage"
        assert result["protected_count"] == 2
        assert result["attention_required_count"] == 2

    def test_future_typed_table_suffix_is_classified_without_allowlist_drift(
        self,
    ):
        import utils.maintenance_tasks as maintenance

        family, live = maintenance._fbref_stage_family(
            "fbref_future_dataset__stg_"
            "fbref_0123456789abcdef_deadbeefcafe"
        )

        assert family == "typed"
        assert live == "fbref_future_dataset"

    def test_batch_stage_names_have_distinct_public_classification(self):
        import utils.maintenance_tasks as maintenance

        classification = maintenance.classify_fbref_staging_table(
            "fbref_table_cells__stg_batch_0123456789abcdef_c"
        )

        assert classification.family == "generic"
        assert classification.owner_kind == "batch"
        assert classification.live_table == "fbref_table_cells"
        assert classification.logical_refresh_id is None

    def test_retained_batch_stage_is_age_guarded_and_never_owner_attributed(
        self, monkeypatch
    ):
        import utils.maintenance_tasks as maintenance

        stage = "fbref_table_cells__stg_batch_0123456789abcdef_c"
        replay_runs = (
            "8ca16a99-4039-44a6-a47d-206037f11e70",
            "e42eeb80-0aa9-42b4-ad0f-ea334698884c",
        )
        monkeypatch.setattr(maintenance, "_list_tables", lambda *_args: [stage])
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_created_at",
            lambda *_args: self.NOW - timedelta(hours=48),
        )
        monkeypatch.setattr(
            maintenance, "_fbref_stage_row_count", lambda *_args: 7
        )
        monkeypatch.setattr(
            maintenance,
            "_fbref_stage_owner_evidence",
            lambda *_args, **_kwargs: {
                "row_count": 7,
                "null_owner_rows": 0,
                "run_ids": replay_runs,
            },
        )
        owner_lookups = []

        result = maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda refresh: owner_lookups.append(refresh),
            run_lookup=self._run,
            before_drop=lambda *_args: pytest.fail(
                "batch stage must never enter automatic drop"
            ),
            apply=True,
            now=self.NOW,
        )

        assert owner_lookups == []
        assert result["protected_count"] == 1
        decision = result["decisions"][0]
        assert decision["stage_family"] == "batch"
        assert decision["stage_row_count"] == 7
        assert decision["age_guard_satisfied"] is True
        assert decision["stage_run_ids"] == list(replay_runs)
        assert decision["reason"] == "batch_stage_requires_recovery_review"
        assert result["attention_required_count"] == 1

    def test_apply_fences_immediately_before_drop(self, monkeypatch):
        maintenance = self._wire(monkeypatch, [self.STAGE])
        events = []
        monkeypatch.setattr(
            maintenance,
            "_drop_fbref_stage",
            lambda _conn, table: events.append(("drop", table)),
        )

        maintenance.janitor_fbref_generic_stages(
            conn=object(),
            owner_lookup=lambda _refresh: self._owner(),
            run_lookup=self._run,
            before_drop=lambda stage, refresh: events.append(
                ("fence", stage, refresh)
            ),
            apply=True,
            now=self.NOW,
        )

        assert events == [
            ("fence", self.STAGE, self.REFRESH),
            ("drop", self.STAGE),
        ]

    def test_apply_requires_explicit_destructive_fence(self):
        import utils.maintenance_tasks as maintenance

        with pytest.raises(ValueError, match="before_drop fence"):
            maintenance.janitor_fbref_generic_stages(
                conn=object(),
                owner_lookup=lambda _refresh: self._owner(),
                run_lookup=self._run,
                apply=True,
                now=self.NOW,
            )


@pytest.mark.unit
class TestFBrefStageJanitorQueryCap:
    """TRINO-GRILL 14.11: the janitor bounds its own Trino session so a
    heavy stage-vs-live probe classifies as inspection_failed in minutes
    instead of burning the nightly compaction window."""

    NOW = datetime(2026, 7, 15, 12, tzinfo=timezone.utc)

    def _run_janitor(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        conn = _MetadataConnection()
        monkeypatch.setattr(maintenance, "_connect", lambda: conn)
        monkeypatch.setattr(maintenance, "_list_tables", lambda *_args: [])
        result = maintenance.janitor_fbref_generic_stages(
            owner_lookup=lambda _refresh: None,
            run_lookup=lambda _run_id: None,
            now=self.NOW,
        )
        return conn, result

    def test_own_session_issues_default_query_cap(self, monkeypatch):
        monkeypatch.delenv("FBREF_STAGE_JANITOR_QUERY_CAP", raising=False)
        conn, result = self._run_janitor(monkeypatch)

        assert conn.statements == [
            "SET SESSION query_max_execution_time = '120s'"
        ]
        assert result["stage_count"] == 0
        assert conn.closed is True

    def test_own_session_respects_env_cap_override(self, monkeypatch):
        monkeypatch.setenv("FBREF_STAGE_JANITOR_QUERY_CAP", "90s")
        conn, _result = self._run_janitor(monkeypatch)

        assert conn.statements == [
            "SET SESSION query_max_execution_time = '90s'"
        ]

    @pytest.mark.parametrize("cap", ["0", "off", " OFF "])
    def test_own_session_skips_cap_on_explicit_opt_out(self, monkeypatch, cap):
        monkeypatch.setenv("FBREF_STAGE_JANITOR_QUERY_CAP", cap)
        conn, _result = self._run_janitor(monkeypatch)

        assert conn.statements == []
        assert conn.closed is True

    @pytest.mark.parametrize(
        "cap",
        [
            "120s' OR 1=1 --",
            "120s; DROP TABLE x",
            "${jndi:ldap://evil}",
            " seconds",
        ],
    )
    def test_own_session_rejects_non_duration_cap_fail_closed(
        self, monkeypatch, cap
    ):
        monkeypatch.setenv("FBREF_STAGE_JANITOR_QUERY_CAP", cap)
        with pytest.raises(ValueError, match="FBREF_STAGE_JANITOR_QUERY_CAP"):
            self._run_janitor(monkeypatch)

    @pytest.mark.parametrize("cap", ["250ms", "2min", "1.5s"])
    def test_own_session_accepts_valid_duration_units(self, monkeypatch, cap):
        monkeypatch.setenv("FBREF_STAGE_JANITOR_QUERY_CAP", cap)
        conn, _result = self._run_janitor(monkeypatch)

        assert conn.statements == [
            f"SET SESSION query_max_execution_time = '{cap}'"
        ]


@pytest.mark.unit
def test_maintenance_wrapper_defaults_to_audit_and_wires_per_drop_fence(
    monkeypatch,
):
    import utils.maintenance_tasks as maintenance
    from scrapers.fbref.control import ControlStore

    run_id = "8ca16a99-4039-44a6-a47d-206037f11e70"
    events = []

    class FakeControl:
        def create_run(self, *_args, **_kwargs):
            return run_id

        def start_run(self, value):
            events.append(("start", value))

        def acquire_publication_lock(self, value, **_kwargs):
            events.append(("acquire", value))

        def renew_publication_lock(self, value, **kwargs):
            events.append(("renew", value, kwargs))

        def assert_publication_lock_owner(self, value, **kwargs):
            events.append(("assert", value, kwargs))

        def release_publication_lock(self, value):
            events.append(("release", value))

        def finish_run(self, value, *, succeeded):
            events.append(("finish", value, succeeded))

        def get_observation_cleanup_evidence(self, _refresh):
            return None

        def get_run(self, _run_id):
            return None

    fake = FakeControl()
    monkeypatch.delenv("FBREF_STAGE_JANITOR_MODE", raising=False)
    monkeypatch.setattr(ControlStore, "from_env", lambda: fake)

    captured = {}

    def fake_janitor(**kwargs):
        captured.update(kwargs)
        kwargs["before_drop"]("stage", "refresh")
        return {"attention_required_count": 0, "mode": "audit"}

    monkeypatch.setattr(
        maintenance, "janitor_fbref_generic_stages", fake_janitor
    )

    result = maintenance.maintain_fbref_generic_stages()

    assert captured["apply"] is False
    assert captured["run_lookup"] == fake.get_run
    assert [event[0] for event in events] == [
        "start",
        "acquire",
        "renew",
        "assert",
        "release",
        "finish",
    ]
    assert events[-1] == ("finish", run_id, True)
    assert result["control_run_id"] == run_id


@pytest.mark.unit
def test_maintenance_audit_mode_fails_when_drop_eligible_stage_remains(
    monkeypatch,
):
    import utils.maintenance_tasks as maintenance
    from scrapers.fbref.control import ControlStore

    finished = []

    class FakeControl:
        def create_run(self, *_args, **_kwargs):
            return "8ca16a99-4039-44a6-a47d-206037f11e70"

        def start_run(self, _run_id):
            pass

        def acquire_publication_lock(self, *_args, **_kwargs):
            pass

        def release_publication_lock(self, _run_id):
            pass

        def finish_run(self, _run_id, *, succeeded):
            finished.append(succeeded)

        def get_observation_cleanup_evidence(self, _refresh):
            return None

        def get_run(self, _run_id):
            return None

    monkeypatch.setattr(ControlStore, "from_env", FakeControl)
    monkeypatch.setattr(
        maintenance,
        "janitor_fbref_generic_stages",
        lambda **_kwargs: {
            "mode": "audit",
            "attention_required_count": 0,
            "eligible_count": 1,
        },
    )

    with pytest.raises(RuntimeError, match="audit_only_eligible=1"):
        maintenance.maintain_fbref_generic_stages(mode="audit")

    assert finished == [False]


@pytest.mark.unit
class TestUnpartitionedCompactionProbe:
    def test_column_not_found_falls_back_to_whole_table_probe(self):
        # #1054: у непартиционированной таблицы в $files нет колонки partition —
        # проба падала COLUMN_NOT_FOUND и валила maintain_whoscored_bronze.
        import utils.maintenance_tasks as maintenance

        class _UnpartitionedConnection(_MetadataConnection):
            def cursor(self):
                cursor = _MetadataCursor(self)
                if not self.statements:
                    original = cursor.execute

                    def failing_execute(sql):
                        original(sql)
                        raise RuntimeError(
                            "TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, "
                            "message=\"line 4:21: Column 'partition' cannot be resolved\")"
                        )

                    cursor.execute = failing_execute
                return cursor

        conn = _UnpartitionedConnection(
            [
                ("s3://bucket/a.parquet", 10, 0),
                ("s3://bucket/b.parquet", 20, 0),
            ]
        )

        probe = maintenance._compaction_candidates(
            conn,
            schema="bronze",
            table="whoscored_seasons",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        )

        assert probe == maintenance._CompactionProbeResult(
            (
                ("s3://bucket/a.parquet", 10),
                ("s3://bucket/b.parquet", 20),
            ),
            0,
        )
        assert conn.closed_cursors == 2
        first = " ".join(conn.statements[0].split())
        second = " ".join(conn.statements[1].split())
        assert "GROUP BY partition" in first
        assert "GROUP BY partition" not in second
        assert "partition," not in second
        assert "CROSS JOIN candidate_partition" in second
        assert "delete_files_count = 0" in second
        assert f"LIMIT {maintenance.COMPACTION_DISCOVERY_MAX_FILES}" in second

    def test_other_probe_errors_still_propagate(self):
        import utils.maintenance_tasks as maintenance

        class _BrokenConnection(_MetadataConnection):
            def cursor(self):
                cursor = _MetadataCursor(self)

                def failing_execute(sql):
                    raise RuntimeError("io error")

                cursor.execute = failing_execute
                return cursor

        with pytest.raises(RuntimeError, match="io error"):
            maintenance._compaction_candidates(
                _BrokenConnection(),
                schema="bronze",
                table="whoscored_seasons",
                max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
            )


@pytest.mark.unit
class TestDeletePartitionCompaction:
    def test_high_churn_allowlist_covers_new_high_churn_tables_without_dups(self):
        from utils.maintenance_tasks import HIGH_CHURN_BRONZE

        assert len(HIGH_CHURN_BRONZE) == len(set(HIGH_CHURN_BRONZE))
        for table in (
            "fotmob_c1_inputs",
            "fbref_schedule",
            "fbref_table_cells",
            "sofascore_schedule",
            "espn_match",
            "transfermarkt_market_value_points",
        ):
            assert table in HIGH_CHURN_BRONZE

    def test_partition_predicate_renders_typed_literals_and_rejects_bad_types(self):
        import utils.maintenance_tasks as maintenance

        pred = maintenance._partition_predicate(
            '{"league":"ENG-PL","season":2526,"day":"2026-12-01","flag":true,"extra":null}',
            {
                "league": "varchar",
                "season": "bigint",
                "day": "date",
                "flag": "boolean",
                "extra": "varchar",
            },
        )
        assert pred == (
            '"league" = \'ENG-PL\' AND "season" = 2526 '
            "AND \"day\" = DATE '2026-12-01' AND \"flag\" = TRUE AND \"extra\" IS NULL"
        )
        assert maintenance._partition_predicate(None, {}, partitioned=False) == ""
        with pytest.raises(RuntimeError, match="missing"):
            maintenance._partition_predicate(None, {}, partitioned=True)

        with pytest.raises(RuntimeError, match="unknown"):
            maintenance._partition_predicate('{"evil":1}', {"league": "varchar"})
        with pytest.raises(RuntimeError, match="integer value"):
            maintenance._partition_predicate('{"season":"2526"}', {"season": "bigint"})
        with pytest.raises(RuntimeError, match="date value"):
            maintenance._partition_predicate('{"day":"bad"}', {"day": "date"})

    def test_probe_delete_partition_candidates_and_unpartitioned_fallback(self):
        import utils.maintenance_tasks as maintenance

        class _DeleteProbeConn:
            def __init__(self, unpartitioned=False, bucketed=False):
                self.unpartitioned = unpartitioned
                self.bucketed = bucketed
                self.statements = []

            def cursor(self):
                owner = self

                class _Cur:
                    def __init__(self):
                        self.rows = []

                    def execute(self, sql):
                        owner.statements.append(sql)
                        if "information_schema.columns" in sql:
                            self.rows = (
                                [("player_id", "bigint")]
                                if owner.bucketed
                                else [("deadline_day", "date")]
                            )
                        elif "SELECT file_path" in sql:
                            self.rows = [("s3://bucket/del1.parquet",), ("s3://bucket/del2.parquet",)]
                        elif owner.unpartitioned and "GROUP BY partition" in sql:
                            raise RuntimeError("COLUMN_NOT_FOUND: 'partition' cannot be resolved")
                        elif owner.unpartitioned:
                            self.rows = [(None, 4, 2048)]
                        elif owner.bucketed:
                            self.rows = [('{"player_id_bucket":7}', 5, 1024)]
                        else:
                            self.rows = [('{"deadline_day":"2026-12-01"}', 12, 4096)]

                    def fetchall(self):
                        return self.rows

                    def close(self):
                        pass

                return _Cur()

        c1 = _DeleteProbeConn(unpartitioned=False)
        cand = maintenance._probe_delete_partition_candidates(
            c1,
            schema="bronze",
            table="fotmob_c1_inputs",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        )
        assert cand is not None
        assert cand.partition_key == '{"deadline_day":"2026-12-01"}'
        assert cand.file_count == 12
        assert cand.total_bytes == 4096
        assert cand.column_types == {"deadline_day": "date"}
        assert cand.next_partition_cursor == '{"deadline_day":"2026-12-01"}'
        assert cand.partitioned is True
        assert cand.delete_paths == ("s3://bucket/del1.parquet", "s3://bucket/del2.parquet")

        c2 = _DeleteProbeConn(unpartitioned=True)
        cand2 = maintenance._probe_delete_partition_candidates(
            c2,
            schema="bronze",
            table="whoscored_seasons",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        )
        assert cand2 is not None
        assert cand2.partition_key is None
        assert cand2.next_partition_cursor is None
        assert cand2.partitioned is False
        assert cand2.delete_paths == ("s3://bucket/del1.parquet", "s3://bucket/del2.parquet")

        # Non-identity transform (e.g. bucket(player_id, 32)) returns None instead of crashing.
        c3 = _DeleteProbeConn(bucketed=True)
        assert maintenance._probe_delete_partition_candidates(
            c3,
            schema="bronze",
            table="whoscored_player_profile_versions",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        ) is None

    def test_probe_delete_partition_sql_guards_seq_prioritizes_multi_file_and_excludes(self):
        import utils.maintenance_tasks as maintenance

        class _SqlCaptureConn:
            def __init__(self, *, unpartitioned=False):
                self.unpartitioned = unpartitioned
                self.statements = []

            def cursor(self):
                owner = self

                class _Cur:
                    def execute(self, sql):
                        owner.statements.append(sql)
                        if owner.unpartitioned and "GROUP BY partition" in sql:
                            raise RuntimeError("COLUMN_NOT_FOUND: 'partition' cannot be resolved")

                    def fetchall(self):
                        return []

                    def close(self):
                        pass

                return _Cur()

        c1 = _SqlCaptureConn()
        assert maintenance._probe_delete_partition_candidates(
            c1,
            schema="bronze",
            table="whoscored_player_stage_stats",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
            excluded_partitions=('{"league":"GER-Bundesliga","season":"2627"}',),
        ) is None
        sql = " ".join(c1.statements[0].split())
        assert "data_count > 0" in sql
        assert "has_null_data_seq" in sql and "has_null_delete_seq" in sql
        assert "max_delete_seq >= min_data_seq" in sql
        assert "ORDER BY CASE WHEN data_count >= 2 THEN 0 ELSE 1 END," in sql
        assert 'partition_key NOT IN (\'{"league":"GER-Bundesliga","season":"2627"}\')' in sql

        # Unpartitioned fallback skips probing when already marked dangling, and includes seq guard otherwise.
        c2 = _SqlCaptureConn(unpartitioned=True)
        assert maintenance._probe_delete_partition_candidates(
            c2,
            schema="bronze",
            table="whoscored_seasons",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
            excluded_partitions=("__unpartitioned__",),
        ) is None
        assert len(c2.statements) == 1

        c3 = _SqlCaptureConn(unpartitioned=True)
        assert maintenance._probe_delete_partition_candidates(
            c3,
            schema="bronze",
            table="whoscored_seasons",
            max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
        ) is None
        unpart_sql = " ".join(c3.statements[1].split())
        assert "count_if(content = 0) > 0" in unpart_sql
        assert "bool_or(content = 0 AND data_sequence_number IS NULL)" in unpart_sql
        assert "bool_or(content IS DISTINCT FROM 0 AND data_sequence_number IS NULL)" in unpart_sql
        assert ">= min(IF(content = 0, data_sequence_number, NULL))" in unpart_sql

        # Fail-closed validation on invalid excluded_partitions entries.
        with pytest.raises(RuntimeError, match="control character"):
            maintenance._probe_delete_partition_candidates(
                _SqlCaptureConn(),
                schema="bronze",
                table="whoscored_player_stage_stats",
                max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
                excluded_partitions=("bad\nkey",),
            )
        with pytest.raises(ValueError, match="sequence"):
            maintenance._probe_delete_partition_candidates(
                _SqlCaptureConn(),
                schema="bronze",
                table="whoscored_player_stage_stats",
                max_input_bytes=maintenance.COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
                excluded_partitions='{"league":"x"}',
            )

    def test_compact_partition_with_deletes_rechecks_live_bounds(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        class _BoundsConn:
            def __init__(self, rows):
                self.rows = rows

            def cursor(self):
                rows = self.rows

                class _Cur:
                    def execute(self, sql):
                        self.sql = sql

                    def fetchall(self):
                        return rows

                    def close(self):
                        pass

                return _Cur()

        executed = []
        monkeypatch.setattr(maintenance, "_exec_alter", lambda _c, sql: executed.append(sql) or {"ok": True})
        candidate = maintenance._DeletePartitionCandidate(
            partition_key='{"deadline_day":"2026-12-01"}',
            file_count=5,
            total_bytes=1024,
            column_types={"deadline_day": "date"},
            next_partition_cursor='{"deadline_day":"2026-12-01"}',
            partitioned=True,
            delete_paths=("s3://bucket/del1.parquet",),
        )

        # Concurrent writes grew partition above candidate.total_bytes (even under 8 GiB run budget) -> skip without ALTER.
        skipped = maintenance._compact_partition_with_deletes(
            _BoundsConn([(5, 1025)]),
            schema="bronze",
            table="fotmob_c1_inputs",
            candidate=candidate,
            max_input_bytes=8 * 1024**3,
            max_files=50,
        )
        assert skipped == {"maintenance_skipped": True, "reason": "delete_partition_exceeded_budget"}
        assert executed == []

        # Concurrent writes pushed partition above COMPACTION_MAX_FILES_PER_PORTION / candidate.file_count -> skip without ALTER.
        skipped_files = maintenance._compact_partition_with_deletes(
            _BoundsConn([(6, 1024)]),
            schema="bronze",
            table="fotmob_c1_inputs",
            candidate=candidate,
            max_input_bytes=8 * 1024**3,
            max_files=50,
        )
        assert skipped_files == {"maintenance_skipped": True, "reason": "delete_partition_exceeded_budget"}
        assert executed == []

        # Within live bounds (even under 8 GiB run budget) -> runs ALTER optimize WHERE <partition>.
        res = maintenance._compact_partition_with_deletes(
            _BoundsConn([(5, 1024)]),
            schema="bronze",
            table="fotmob_c1_inputs",
            candidate=candidate,
            max_input_bytes=8 * 1024**3,
            max_files=50,
        )
        assert res == {"ok": True}
        assert len(executed) == 1 and '"deadline_day" = DATE \'2026-12-01\'' in executed[0]

    def test_maintain_iceberg_tables_ignores_vanished_staging_table(self, monkeypatch):
        import utils.maintenance_tasks as maintenance

        monkeypatch.setattr(maintenance, "_connect", lambda: _MetadataConnection())
        monkeypatch.setattr(
            maintenance,
            "_list_tables",
            lambda _conn, _schema: ["espn_match", "espn_match__stg_vanished"],
        )

        def _retain(_conn, fq, _retention):
            if "__stg_" in fq:
                raise RuntimeError("TABLE_NOT_FOUND: does not exist")
            return {}

        monkeypatch.setattr(maintenance, "_maintain_one", _retain)
        result = maintenance.maintain_iceberg_tables(
            schemas=("bronze",),
            table_filter=("espn_match", "espn_match__stg_vanished"),
            compact_live_files=False,
        )
        assert result["failures"] == []
        assert result["retention_tables_succeeded"] == 1
