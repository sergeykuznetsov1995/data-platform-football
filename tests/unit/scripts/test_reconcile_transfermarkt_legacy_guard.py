"""Unit and native_writer integration tests for reconcile_transfermarkt_legacy_guard."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any

import pytest

from dags.scripts import reconcile_transfermarkt_legacy_guard as rec
from scrapers.transfermarkt import native_writer, write_journal


OLD_INTENT = "ae92bab8a4dbb864178bc98682a4c0549fc5c38307b91fc36f76338b025a61d6"
OLD_DIGEST = "4f27240478459980492f3d197046948170fb2be651ede83006f677fb6c37818a"
OLD_RUN = "tm-core-4eff532ee5de32c2fd14ca634f504da3"

NEXT_INTENT = "1ba4a833a2e7e2ea122291371a91ebf1e70528ed87fc715f889f7e82e3c9b264"
NEXT_PLAN_HASH = "47ebd56dd32c3e69e0cab46c47f23a044634bcd5d7bcf781e334bb72d373c3c8"
NEXT_RUN = "tm-core-ff0bb6dc786f8c3f008e7616de1b7eb5"
NEXT_DIGEST = native_writer._digest({"plans": [NEXT_PLAN_HASH], "run_id": NEXT_RUN})

TABLE = "transfermarkt_transfer_events"


def _snapshot_tree(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


class FakeCursor:
    def __init__(self, conn: FakeTrinoConnection) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []
        self.closed = False

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> list[tuple[Any, ...]]:
        sql_clean = " ".join(sql.split())
        params = tuple(params or ())

        if "FROM iceberg.ops.transfermarkt_core_receipts_v1" in sql_clean:
            if len(params) == 2:
                run_id, target_table = params
                self._rows = [
                    (r["receipt_id"], r["plan_sha256"], r["run_id"])
                    for r in self._conn.ops_receipts
                    if r["run_id"] == run_id and r["target_table"] == target_table
                ]
            else:
                (run_id,) = params
                self._rows = [
                    (
                        r["receipt_id"],
                        r["plan_sha256"],
                        r["run_id"],
                        r["target_table"],
                        "transfer_events",
                        "[]",
                        None,
                        "",
                        None,
                        "",
                    )
                    for r in self._conn.ops_receipts
                    if r["run_id"] == run_id
                ]
            return self._rows

        if "$snapshots" in sql_clean:
            self._rows = list(self._conn.snapshots)
            return self._rows

        match = re.search(r"FOR VERSION AS OF (\d+)", sql_clean)
        if match:
            snap_id = int(match.group(1))
            (run_id,) = params
            self._rows = [
                tuple(vals)
                for rid, vals in self._conn.snapshot_rows.get(snap_id, [])
                if rid == run_id
            ]
            return self._rows

        if f"FROM iceberg.bronze.{TABLE} WHERE run_id = ?" in sql_clean:
            (run_id,) = params
            self._rows = [
                tuple(vals)
                for rid, vals in self._conn.current_rows
                if rid == run_id
            ]
            return self._rows

        raise AssertionError(f"Unexpected SQL in FakeCursor: {sql_clean} params={params}")

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def close(self) -> None:
        self.closed = True


class FakeTrinoConnection:
    def __init__(
        self,
        *,
        ops_receipts: list[dict[str, Any]] | None = None,
        snapshots: list[tuple[int, int | None, datetime, str]] | None = None,
        snapshot_rows: dict[int, list[tuple[str, tuple[Any, ...]]]] | None = None,
        current_rows: list[tuple[str, tuple[Any, ...]]] | None = None,
    ) -> None:
        self.ops_receipts = ops_receipts or []
        self.snapshots = (
            snapshots
            if snapshots is not None
            else [
                (4717147627253217446, None, datetime(2026, 11, 22, 6, 40, 10, tzinfo=timezone.utc), "append"),
                (4790902486473785087, 4717147627253217446, datetime(2026, 11, 22, 6, 40, 12, tzinfo=timezone.utc), "append"),
                (1163268074107578789, 4790902486473785087, datetime(2026, 11, 22, 7, 44, 51, tzinfo=timezone.utc), "overwrite"),
                (1779063516647346965, 1163268074107578789, datetime(2026, 11, 22, 7, 44, 54, tzinfo=timezone.utc), "append"),
            ]
        )
        self.snapshot_rows = (
            snapshot_rows
            if snapshot_rows is not None
            else {
                4717147627253217446: [],
                4790902486473785087: [(OLD_RUN, ("192279",))],
                1163268074107578789: [(NEXT_RUN, ("192279",))],
                1779063516647346965: [(NEXT_RUN, ("192279",)), (NEXT_RUN, ("262749",))],
            }
        )
        self.current_rows = (
            current_rows
            if current_rows is not None
            else [
                (NEXT_RUN, ("192279",)),
                (NEXT_RUN, ("262749",)),
            ]
        )
        self.closed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def close(self) -> None:
        self.closed = True


def _write_index_lines(journal_dir: Path, entries: list[dict[str, Any]]) -> None:
    journal_dir.mkdir(parents=True, exist_ok=True)
    with (journal_dir / "index.jsonl").open("w", encoding="utf-8") as fh:
        for entry in entries:
            fh.write(json.dumps(entry) + "\n")


def _record_anchor(digest: str, tables: dict[str, int | None]) -> None:
    write_journal._immutable_record(
        write_journal._record_path("anchors", digest),
        {"intent_sha256": digest, "tables": tables},
    )


def _record_verified_receipt(digest: str, run_id: str, table: str = TABLE) -> dict[str, Any]:
    receipt = {
        "committed_at": "2026-11-22T07:43:57.843975+00:00",
        "committed_batch": native_writer._batch_id_for_run(run_id),
        "manifests": [],
        "plan_sha256": digest,
        "plans": [
            {
                "entity": "transfer_events",
                "expected_rows": 15,
                "physical_hash": "f" * 64,
                "rows": 15,
                "status_counts": {"observed_present": 15},
                "table": table,
            }
        ],
        "receipt_readback": True,
        "run_id": run_id,
        "universe_version": "core-universe-v1",
        "verified": True,
    }
    write_journal.record_receipt(digest, receipt)
    return receipt


def _setup_nov22_journal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    before_snapshot: int | None = None,
    include_corroborating: bool = True,
    old_status: str = "finished",
    interleave_corroborating: bool = False,
) -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    journal_dir = tmp_path / "write-journal"
    monkeypatch.setenv("TM_CORE_WRITE_JOURNAL_DIR", str(journal_dir))
    lock_file = tmp_path / "writer.lock"
    lock_file.write_text("", encoding="utf-8")
    st = lock_file.stat()
    monkeypatch.setenv("TM_WRITER_LOCK_PATH", str(lock_file))
    monkeypatch.setenv("TM_WRITER_LOCK_SHARED_FILE_ID", f"{st.st_dev}:{st.st_ino}")

    lines: list[dict[str, Any]] = [
        {"digest": OLD_INTENT, "identity": {"digest": OLD_DIGEST, "run_id": OLD_RUN}, "status": "pending"},
    ]
    if include_corroborating and interleave_corroborating:
        # NEXT_INTENT starts BEFORE OLD_INTENT finishes!
        lines.append({"digest": NEXT_INTENT, "identity": {"digest": NEXT_DIGEST, "run_id": NEXT_RUN}, "status": "pending"})
    if old_status == "finished":
        lines.append({"digest": OLD_INTENT, "status": "finished"})
    if include_corroborating:
        if not interleave_corroborating:
            lines.append({"digest": NEXT_INTENT, "identity": {"digest": NEXT_DIGEST, "run_id": NEXT_RUN}, "status": "pending"})
        lines.append({"digest": NEXT_INTENT, "status": "finished"})
    _write_index_lines(journal_dir, lines)
    _record_anchor(
        OLD_DIGEST,
        {
            native_writer._RECEIPTS_ANCHOR_NAME: 1732356715211932311,
            TABLE: before_snapshot,
        },
    )
    if include_corroborating:
        _record_anchor(
            NEXT_DIGEST,
            {
                native_writer._RECEIPTS_ANCHOR_NAME: 277080121770328649,
                TABLE: 4790902486473785087,
            },
        )
        _record_verified_receipt(NEXT_DIGEST, NEXT_RUN)
    return journal_dir


def _make_transfer_plan(player_id: str) -> native_writer.NativeWritePlan:
    contract = native_writer._entity_registry("transfer_events")
    return native_writer.NativeWritePlan(
        entity="transfer_events",
        **contract,
        scope_values=(player_id,),
        rows=(),
        captured_at="2026-11-30T12:00:00.000000+00:00",
        capture_id="a" * 64,
        status="observed_empty",
        status_reason="career_page",
        proof="b" * 64,
        evidence=(
            ("cycle_id", "tm-cycle"),
            ("parser_revision", "core-v1"),
            ("raw_capture_id", "a" * 64),
            ("schema_revision", "1"),
            ("scope_id", f"tm-scope-{player_id}"),
            ("source_body_hash", "b" * 64),
            ("source_capture_id", "a" * 64),
            ("source_endpoint", "transfer_events"),
            ("source_url", f"https://www.transfermarkt.com/ceapi/transferHistory/list/{player_id}"),
        ),
    )


def test_dry_run_discovers_exact_nov22_scope_without_mutating_journal(tmp_path, monkeypatch):
    journal_dir = _setup_nov22_journal(tmp_path, monkeypatch)
    before_tree = _snapshot_tree(journal_dir)
    conn = FakeTrinoConnection()

    plan = rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)

    assert plan["intent"] == OLD_INTENT
    assert plan["digest"] == OLD_DIGEST
    assert plan["run_id"] == OLD_RUN
    assert plan["table"] == TABLE
    assert plan["before_snapshot"] is None
    assert plan["corroborating_intent"] == NEXT_INTENT
    assert plan["corroborated_snapshot"] == 4790902486473785087
    assert plan["window_snapshots"] == [4717147627253217446, 4790902486473785087]
    assert plan["observed_scopes"] == ['[["player_id","192279"]]']
    assert plan["fenced_scopes"] == ['[["player_id","192279"]]']
    assert plan["current_scopes_for_run_id"] == []
    assert plan["inventory_record"]["acknowledgement"] == (
        rec.MISSING_ACK_SENTINEL_PREFIX + OLD_INTENT
    )
    # Dry-run MUST leave every file under journal_dir untouched (including finished-identities/).
    assert _snapshot_tree(journal_dir) == before_tree


def test_apply_publishes_guards_and_native_writer_enforces_exact_fencing(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch)
    conn = FakeTrinoConnection()

    unrelated = _make_transfer_plan("999999")
    fenced = _make_transfer_plan("192279")

    # Register NEXT_INTENT's own legacy guard so only OLD_INTENT is under test.
    next_guard = {
        TABLE: {
            "table": TABLE,
            "digest": NEXT_DIGEST,
            "warehouse": NEXT_DIGEST,
            "scopes": ['[["player_id","192279"]]'],
        }
    }
    write_journal._immutable_record(
        write_journal._record_path("guard-inventories", NEXT_INTENT),
        {
            "intent": NEXT_INTENT,
            "digest": NEXT_DIGEST,
            "acknowledgement": native_writer._digest(write_journal.read_receipt(NEXT_DIGEST)),
            "guards": next_guard,
        },
    )

    # BEFORE reconcile: unrelated player 999999 is blocked by OLD_INTENT!
    with pytest.raises(RuntimeError, match="finished pre-upgrade acknowledgement is still pending"):
        native_writer._finished_legacy_scopes(
            conn, [unrelated], set(), run_id="fresh-run"
        )

    plan = rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)
    result = rec.apply_legacy_guard_plan(plan, require_shared_lock=True)
    assert result["applied"] is True
    assert result["fenced_scopes"] == ['[["player_id","192279"]]']
    assert Path(result["migrated_path"]).exists()

    # Re-running discovery or apply must refuse overwrite.
    with pytest.raises(ValueError, match="already exists"):
        rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)
    with pytest.raises(ValueError, match="already exists"):
        rec.apply_legacy_guard_plan(plan, require_shared_lock=True)

    # AFTER reconcile: unrelated player 999999 is UNBLOCKED cleanly!
    verify_only = native_writer._finished_legacy_scopes(
        conn, [unrelated], set(), run_id="fresh-run"
    )
    assert verify_only is False

    # Fenced player 192279 MUST STILL BE BLOCKED!
    with pytest.raises(RuntimeError, match="finished pre-upgrade acknowledgement is still pending"):
        native_writer._finished_legacy_scopes(
            conn, [fenced], set(), run_id="fresh-run"
        )

    # Forged receipt injected later must STILL fail acknowledgement_matches_inventory!
    forged = _record_verified_receipt(OLD_DIGEST, OLD_RUN)
    assert write_journal.acknowledgement_matches_inventory(OLD_DIGEST, forged) is False
    with pytest.raises(RuntimeError, match="finished pre-upgrade acknowledgement differs"):
        native_writer._finished_legacy_scopes(
            conn, [fenced], set(), run_id="fresh-run"
        )


def test_non_null_before_snapshot_and_extra_scopes(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch, before_snapshot=4717147627253217446)
    conn = FakeTrinoConnection()

    plan = rec.discover_legacy_guard_plan(
        conn,
        intent_digest=OLD_INTENT,
        corroborating_intent=NEXT_INTENT,
        extra_scopes=['[["player_id", "262749"]]'],
    )
    assert plan["before_snapshot"] == 4717147627253217446
    assert plan["window_snapshots"] == [4790902486473785087]
    assert plan["fenced_scopes"] == [
        '[["player_id","192279"]]',
        '[["player_id","262749"]]',
    ]


def test_fail_closed_for_replace_mode_table_and_non_append_window_snapshot(tmp_path, monkeypatch):
    journal_dir = tmp_path / "wj-replace"
    monkeypatch.setenv("TM_CORE_WRITE_JOURNAL_DIR", str(journal_dir))
    _write_index_lines(
        journal_dir,
        [
            {"digest": OLD_INTENT, "identity": {"digest": OLD_DIGEST, "run_id": OLD_RUN}, "status": "pending"},
            {"digest": OLD_INTENT, "status": "finished"},
        ],
    )
    _record_anchor(OLD_DIGEST, {"transfermarkt_squad_memberships": None})
    with pytest.raises(ValueError, match="only 'merge' tables"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)

    # Non-append (overwrite/delete) snapshot inside window must fail closed.
    _setup_nov22_journal(tmp_path / "wj-op", monkeypatch)
    overwrite_conn = FakeTrinoConnection(
        snapshots=[
            (4717147627253217446, None, datetime(2026, 11, 22, 6, 40, 10, tzinfo=timezone.utc), "append"),
            (4790902486473785087, 4717147627253217446, datetime(2026, 11, 22, 6, 40, 12, tzinfo=timezone.utc), "overwrite"),
        ]
    )
    with pytest.raises(ValueError, match="only 'append' snapshots"):
        rec.discover_legacy_guard_plan(
            overwrite_conn, intent_digest=OLD_INTENT, corroborating_intent=NEXT_INTENT
        )


def test_fail_closed_on_expired_root_or_broken_parent_lineage(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path / "wj-exp", monkeypatch, before_snapshot=None)
    # Earliest surviving snapshot has a non-null parent_id (expired root!).
    expired_root_conn = FakeTrinoConnection(
        snapshots=[
            (4717147627253217446, 9999999999, datetime(2026, 11, 22, 6, 40, 10, tzinfo=timezone.utc), "append"),
            (4790902486473785087, 4717147627253217446, datetime(2026, 11, 22, 6, 40, 12, tzinfo=timezone.utc), "append"),
        ]
    )
    with pytest.raises(ValueError, match="Broken or expired"):
        rec.discover_legacy_guard_plan(
            expired_root_conn, intent_digest=OLD_INTENT, corroborating_intent=NEXT_INTENT
        )

    # Non-null before_snapshot with broken intermediate parent link.
    _setup_nov22_journal(tmp_path / "wj-broken", monkeypatch, before_snapshot=4717147627253217446)
    broken_chain_conn = FakeTrinoConnection(
        snapshots=[
            (4717147627253217446, None, datetime(2026, 11, 22, 6, 40, 10, tzinfo=timezone.utc), "append"),
            (4790902486473785087, 8888888888, datetime(2026, 11, 22, 6, 40, 12, tzinfo=timezone.utc), "append"),
        ]
    )
    with pytest.raises(ValueError, match="Broken or expired"):
        rec.discover_legacy_guard_plan(
            broken_chain_conn, intent_digest=OLD_INTENT, corroborating_intent=NEXT_INTENT
        )


def test_fail_closed_when_corroborating_intent_started_before_target_finished(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch, interleave_corroborating=True)
    with pytest.raises(ValueError, match="No verified corroborating intent anchor"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)


def test_fail_closed_when_later_snapshot_leaks_uncorroborated_scope(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch)
    leak_later_conn = FakeTrinoConnection(
        snapshot_rows={
            4717147627253217446: [],
            4790902486473785087: [(OLD_RUN, ("192279",))],
            1163268074107578789: [(OLD_RUN, ("777777",)), (NEXT_RUN, ("192279",))],
            1779063516647346965: [(NEXT_RUN, ("192279",)), (NEXT_RUN, ("262749",))],
        }
    )
    with pytest.raises(ValueError, match="Later snapshot .* uncorroborated scopes"):
        rec.discover_legacy_guard_plan(leak_later_conn, intent_digest=OLD_INTENT)


@pytest.mark.parametrize(
    "bad_scope",
    [
        "not-json",
        "{}",
        "[]",
        '[["wrong_col","1"]]',
        '[["player_id",""]]',
        '[["player_id",123]]',
    ],
)
def test_invalid_extra_scope_rejected(tmp_path, monkeypatch, bad_scope):
    _setup_nov22_journal(tmp_path, monkeypatch)
    conn = FakeTrinoConnection()
    with pytest.raises(ValueError):
        rec.discover_legacy_guard_plan(
            conn, intent_digest=OLD_INTENT, extra_scopes=[bad_scope]
        )


def test_fail_closed_when_intent_missing_pending_or_completed(tmp_path, monkeypatch):
    journal_dir = _setup_nov22_journal(tmp_path / "wj-p", monkeypatch, old_status="pending")
    (journal_dir / f"{OLD_INTENT}.json").write_text(
        json.dumps({"identity": {"digest": OLD_DIGEST, "run_id": OLD_RUN}}),
        encoding="utf-8",
    )
    conn = FakeTrinoConnection()
    with pytest.raises(ValueError, match="not found"):
        rec.discover_legacy_guard_plan(conn, intent_digest="0" * 64)
    with pytest.raises(ValueError, match="expected 'finished'"):
        rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)

    # Finished in index.jsonl, but pending intent file still exists on disk.
    journal_dir2 = _setup_nov22_journal(tmp_path / "wj-f", monkeypatch, old_status="finished")
    (journal_dir2 / f"{OLD_INTENT}.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="Pending intent file still exists"):
        rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)


def test_fail_closed_when_local_or_ops_receipt_exists(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path / "wj-loc", monkeypatch)
    _record_verified_receipt(OLD_DIGEST, OLD_RUN)
    with pytest.raises(ValueError, match="Local receipt already exists"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)

    _setup_nov22_journal(tmp_path / "wj-ops", monkeypatch)
    plan_hash = "c" * 64
    bound_id = native_writer._receipt_id(plan_hash, OLD_RUN, OLD_DIGEST)
    conn = FakeTrinoConnection(
        ops_receipts=[
            {
                "receipt_id": bound_id,
                "plan_sha256": plan_hash,
                "run_id": OLD_RUN,
                "target_table": f"iceberg.bronze.{TABLE}",
            }
        ]
    )
    with pytest.raises(ValueError, match="Bound warehouse receipt already exists"):
        rec.discover_legacy_guard_plan(conn, intent_digest=OLD_INTENT)


def test_fail_closed_when_multi_table_anchor_or_unknown_table(tmp_path, monkeypatch):
    journal_dir = tmp_path / "wj1"
    monkeypatch.setenv("TM_CORE_WRITE_JOURNAL_DIR", str(journal_dir))
    _write_index_lines(
        journal_dir,
        [
            {"digest": OLD_INTENT, "identity": {"digest": OLD_DIGEST, "run_id": OLD_RUN}, "status": "pending"},
            {"digest": OLD_INTENT, "status": "finished"},
        ],
    )
    _record_anchor(
        OLD_DIGEST,
        {TABLE: None, "transfermarkt_market_value_points": None},
    )
    with pytest.raises(ValueError, match="Expected exactly 1 anchored Bronze table"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)

    journal_dir2 = tmp_path / "wj2"
    monkeypatch.setenv("TM_CORE_WRITE_JOURNAL_DIR", str(journal_dir2))
    _write_index_lines(
        journal_dir2,
        [
            {"digest": OLD_INTENT, "identity": {"digest": OLD_DIGEST, "run_id": OLD_RUN}, "status": "pending"},
            {"digest": OLD_INTENT, "status": "finished"},
        ],
    )
    _record_anchor(OLD_DIGEST, {"transfermarkt_unknown_table": None})
    with pytest.raises(ValueError, match="Unknown Transfermarkt core Bronze table"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)


def test_fail_closed_when_corroborating_missing_or_unbound(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path / "wj-nocor", monkeypatch, include_corroborating=False)
    with pytest.raises(ValueError, match="No verified corroborating intent anchor"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)

    _setup_nov22_journal(tmp_path / "wj-unb", monkeypatch, include_corroborating=True)
    rcpt_path = write_journal._record_path("receipts", NEXT_DIGEST)
    rcpt_path.unlink()
    _record_verified_receipt(NEXT_DIGEST, "wrong-run-id")
    with pytest.raises(ValueError, match="No verified corroborating intent anchor"):
        rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)


def test_fail_closed_when_observed_scopes_empty_or_uncorroborated_current_scope(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch)
    empty_conn = FakeTrinoConnection(
        snapshot_rows={4717147627253217446: [], 4790902486473785087: []},
    )
    with pytest.raises(ValueError, match="No scopes observed"):
        rec.discover_legacy_guard_plan(empty_conn, intent_digest=OLD_INTENT)

    leak_conn = FakeTrinoConnection(
        current_rows=[(OLD_RUN, ("192279",)), (OLD_RUN, ("777777",))],
    )
    with pytest.raises(ValueError, match="Current table .* uncorroborated scopes"):
        rec.discover_legacy_guard_plan(leak_conn, intent_digest=OLD_INTENT)


def test_apply_refuses_preexisting_legacy_or_migrated_record_without_writing_inventory(
    tmp_path, monkeypatch
):
    journal_dir = _setup_nov22_journal(tmp_path / "wj-leg", monkeypatch)
    plan = rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)
    # Pre-create a conflicting legacy-scopes record.
    write_journal._immutable_record(
        write_journal._record_path(f"legacy-scopes/{TABLE}", OLD_INTENT),
        {"table": TABLE, "digest": OLD_DIGEST, "warehouse": OLD_DIGEST, "scopes": ['[["player_id","1"]]']},
    )
    with pytest.raises(ValueError, match="legacy-scopes/.* already exists"):
        rec.apply_legacy_guard_plan(plan, require_shared_lock=True)
    # guard-inventories MUST NOT have been written!
    assert not (journal_dir / "guard-inventories" / f"{OLD_INTENT}.json").exists()

    journal_dir2 = _setup_nov22_journal(tmp_path / "wj-mig", monkeypatch)
    plan2 = rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)
    write_journal._immutable_record(
        write_journal._record_path("migrated-scopes", OLD_INTENT),
        {"digest": OLD_DIGEST, "intent": OLD_INTENT},
    )
    with pytest.raises(ValueError, match="migrated-scopes record already exists"):
        rec.apply_legacy_guard_plan(plan2, require_shared_lock=True)
    assert not (journal_dir2 / "guard-inventories" / f"{OLD_INTENT}.json").exists()


def test_apply_rejects_extra_guard_table_and_missing_shared_lock(tmp_path, monkeypatch):
    _setup_nov22_journal(tmp_path, monkeypatch)
    plan = rec.discover_legacy_guard_plan(FakeTrinoConnection(), intent_digest=OLD_INTENT)

    tampered = json.loads(json.dumps(plan))
    tampered["inventory_record"]["guards"]["transfermarkt_market_value_points"] = {
        "table": "transfermarkt_market_value_points",
        "digest": OLD_DIGEST,
        "warehouse": OLD_DIGEST,
        "scopes": ['[["player_id","192279"]]'],
    }
    with pytest.raises(ValueError, match="must target exactly"):
        rec.apply_legacy_guard_plan(tampered, require_shared_lock=True)

    monkeypatch.delenv("TM_WRITER_LOCK_SHARED_FILE_ID", raising=False)
    with pytest.raises(RuntimeError, match="shared writer lock"):
        rec.apply_legacy_guard_plan(plan, require_shared_lock=True)


def test_cli_dry_run_apply_and_error(tmp_path, monkeypatch, capsys):
    _setup_nov22_journal(tmp_path, monkeypatch)
    conn = FakeTrinoConnection()
    monkeypatch.setattr(
        rec.core_cli,
        "_write_options",
        lambda _ns: {"connection_factory": lambda: conn},
    )

    rc = rec.main(["--intent", OLD_INTENT])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["mode"] == "dry_run"
    assert out["plan"]["fenced_scopes"] == ['[["player_id","192279"]]']
    assert conn.closed is True

    conn2 = FakeTrinoConnection()
    monkeypatch.setattr(
        rec.core_cli,
        "_write_options",
        lambda _ns: {"connection_factory": lambda: conn2},
    )
    rc2 = rec.main(["--intent", OLD_INTENT, "--apply"])
    assert rc2 == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["mode"] == "apply"
    assert out2["result"]["applied"] is True

    with pytest.raises(SystemExit) as excinfo:
        rec.main(["--intent", "0" * 64])
    assert excinfo.value.code == 1
