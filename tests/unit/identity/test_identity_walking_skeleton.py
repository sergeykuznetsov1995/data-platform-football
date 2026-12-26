"""Tests for the P0 walking skeleton: ULIDs, 0-diff replay, redirects, vetoes, backup/restore."""

from __future__ import annotations

from pathlib import Path

import pytest

from identity.ids import EntityType, SourceRefKey, allocate_entity_id, validate_entity_id
from identity.store import (
    CircuitBreakerTripped,
    IdentityStore,
    MergeCandidateMeta,
    SourceRefRecord,
    VetoViolationError,
    compute_store_fingerprint,
)


def test_ulid_allocator_and_validation():
    ids = set()
    for etype in EntityType:
        eid = allocate_entity_id(etype)
        assert validate_entity_id(eid, etype) is etype
        assert eid not in ids
        ids.add(eid)
    with pytest.raises(ValueError):
        validate_entity_id("plr_12345")
    with pytest.raises(ValueError):
        validate_entity_id(allocate_entity_id(EntityType.CLUB), EntityType.TEAM)


def test_replay_against_saved_state_gives_zero_diff(tmp_path: Path):
    db = tmp_path / "identity.duckdb"
    refs = [
        SourceRefRecord(SourceRefKey("whoscored", "player_id", "global", "10"), EntityType.PLAYER, "Alice"),
        SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "20"), EntityType.PLAYER, "Bob"),
        SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "30"), EntityType.PLAYER, "Carol"),
    ]
    with IdentityStore(db) as store:
        r1 = store.reconcile_source_refs("run_1", refs)
        assert r1.created == 3
        assert r1.total_changes == 3
        fp1 = compute_store_fingerprint(store)
        map1 = dict(
            store.con.execute(
                "SELECT source_system || ':' || source_id, entity_id FROM source_ref_current"
            ).fetchall()
        )

    # Reopen saved state with reversed input order: must produce 0 changes and identical IDs.
    with IdentityStore(db) as store:
        r2 = store.reconcile_source_refs("run_2", list(reversed(refs)))
        assert r2.total_changes == 0
        assert r2.unchanged == 3
        fp2 = compute_store_fingerprint(store)
        map2 = dict(
            store.con.execute(
                "SELECT source_system || ':' || source_id, entity_id FROM source_ref_current"
            ).fetchall()
        )
    assert fp1 == fp2
    assert map1 == map2


def test_missing_source_id_marks_stale_without_deleting_entity():
    k1 = SourceRefKey("sofascore", "player_id", "global", "101")
    k2 = SourceRefKey("sofascore", "player_id", "global", "102")
    ns = {("sofascore", "player_id", "global")}

    with IdentityStore(":memory:") as store:
        store.reconcile_source_refs(
            "run_1",
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            covered_namespaces=ns,
        )
        orig_eid = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '102'"
        ).fetchone()[0]

        # k2 disappears in run_2 -> marked stale, entity still exists in entity table
        r2 = store.reconcile_source_refs(
            "run_2",
            [SourceRefRecord(k1, EntityType.PLAYER)],
            covered_namespaces=ns,
        )
        assert r2.staled == 1
        assert store.con.execute("SELECT COUNT(*) FROM entity").fetchone()[0] == 2
        assert store.con.execute(
            "SELECT COUNT(*) FROM source_ref_current WHERE source_id = '102'"
        ).fetchone()[0] == 0

        # k2 reappears in run_3 -> reactivates to the exact SAME entity_id
        r3 = store.reconcile_source_refs(
            "run_3",
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            covered_namespaces=ns,
        )
        assert r3.reactivated == 1
        new_eid = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '102'"
        ).fetchone()[0]
        assert new_eid == orig_eid


def test_redirect_chain_collapses_and_never_reuses_ids():
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        refs = [
            SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "1"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "2"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("whoscored", "player_id", "global", "3"), EntityType.PLAYER),
        ]
        store.reconcile_source_refs("r1", refs)
        eids = dict(
            store.con.execute("SELECT source_system, entity_id FROM source_ref_current").fetchall()
        )
        e1, e2, e3 = eids["sofascore"], eids["fotmob"], eids["whoscored"]

        store.merge_entities("r2", e1, e2, reason="match_1_2")
        store.merge_entities("r3", e2, e3, reason="match_2_3")

        assert store.resolve_redirect(e1) == e3
        assert store.resolve_redirect(e2) == e3
        # Collapsed directly in redirect table
        rows = dict(store.con.execute("SELECT old_entity_id, current_entity_id FROM redirect").fetchall())
        assert rows == {e1: e3, e2: e3}
        # source_ref_current projects all three external refs to e3
        active = {
            r[0]
            for r in store.con.execute("SELECT entity_id FROM source_ref_current").fetchall()
        }
        assert active == {e3}


def test_hard_vetoes_and_fbref_birth_year_exemption():
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        refs = [
            SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "1"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "2"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("fbref", "player_id", "global", "abc12345"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "99"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("clubelo", "club_key", "global", "~ENG:Test FC"), EntityType.CLUB),
            SourceRefRecord(SourceRefKey("sofascore", "team_id", "global", "555"), EntityType.CLUB),
        ]
        store.reconcile_source_refs("r1", refs)
        e = {
            r[0]: r[1]
            for r in store.con.execute(
                "SELECT source_system || ':' || source_id, entity_id FROM source_ref_current"
            ).fetchall()
        }

        with pytest.raises(VetoViolationError, match="cannot_link_same_match"):
            store.merge_entities("r2", e["sofascore:1"], e["fotmob:2"], meta=MergeCandidateMeta(cannot_link=True))

        with pytest.raises(VetoViolationError, match="gender_age_group_isolation"):
            store.merge_entities(
                "r2",
                e["sofascore:1"],
                e["fotmob:2"],
                meta=MergeCandidateMeta(left_gender="male", right_gender="female"),
            )

        with pytest.raises(VetoViolationError, match="confirmed_dob_conflict"):
            store.merge_entities(
                "r2",
                e["sofascore:1"],
                e["fotmob:2"],
                meta=MergeCandidateMeta(left_dob="1995-05-10", right_dob="1996-05-10"),
            )

        with pytest.raises(VetoViolationError, match="clubelo_provisional_quarantine"):
            store.merge_entities(
                "r2",
                e["clubelo:~ENG:Test FC"],
                e["sofascore:555"],
                meta=MergeCandidateMeta(left_clubelo_key="~ENG:Test FC", match_signatures_count=2),
            )

        with pytest.raises(VetoViolationError, match="same_source_duplicate_id"):
            store.merge_entities("r2", e["sofascore:1"], e["sofascore:99"])

        # FBref birth_year is a soft signal and MUST NOT trigger confirmed_dob_conflict
        dec_id = store.merge_entities(
            "r2",
            e["sofascore:1"],
            e["fbref:abc12345"],
            meta=MergeCandidateMeta(
                left_dob="1995-05-10",
                right_dob="1996-01-01",
                right_dob_source_field="fbref.birth_year",
            ),
        )
        assert dec_id.startswith("dec_")


def test_circuit_breaker_trips_on_abnormal_merge_share():
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=0.005) as store:
        refs = [
            SourceRefRecord(SourceRefKey("sofascore", "player_id", "global", "1"), EntityType.PLAYER),
            SourceRefRecord(SourceRefKey("fotmob", "player_id", "global", "2"), EntityType.PLAYER),
        ]
        store.reconcile_source_refs("r1", refs)
        eids = [r[0] for r in store.con.execute("SELECT entity_id FROM entity").fetchall()]
        with pytest.raises(CircuitBreakerTripped):
            store.merge_entities("r2", eids[0], eids[1], proposed_merges_in_run=1)


def test_human_decisions_backup_and_restore_survive_rebuild(tmp_path: Path):
    backup_dir = tmp_path / "human_backup"
    key = SourceRefKey("whoscored", "player_id", "global", "42")
    with IdentityStore(":memory:") as store:
        ov_id = store.record_manual_override(
            action="link",
            entity_type=EntityType.PLAYER,
            reason="confirmed_by_video",
            reviewer="owner",
            key=key,
        )
        rev_id = store.add_review_item(
            queue="player",
            entity_type=EntityType.PLAYER,
            reason_code="grey_zone_name",
            run_id="r1",
            left_ref=key.as_token(),
            right_ref="fotmob:player_id:global:99",
        )
        store.resolve_review_item(rev_id, resolution_status="resolved_link", reviewer="owner", note="ok")
        store.export_human_decisions(backup_dir)

    # Simulate full rebuild onto a brand-new empty store
    with IdentityStore(":memory:") as rebuilt:
        restored = rebuilt.restore_human_decisions(backup_dir)
        assert restored == {"manual_override": 1, "review_item": 1}
        assert rebuilt.con.execute(
            "SELECT override_id FROM manual_override"
        ).fetchone()[0] == ov_id
        assert rebuilt.con.execute(
            "SELECT status FROM review_item WHERE review_item_id = ?",
            [rev_id],
        ).fetchone()[0] == "resolved_link"
        # Re-resolving an already-resolved item must be refused.
        with pytest.raises(ValueError, match="already resolved"):
            rebuilt.resolve_review_item(
                rev_id, resolution_status="dismissed", reviewer="other"
            )

    # Unexpected column in JSONL backup must be rejected.
    bad_backup = tmp_path / "bad_backup"
    bad_backup.mkdir()
    (bad_backup / "manual_override.jsonl").write_text(
        '{"override_id":"ovr_1","bogus_col":"x"}\n', encoding="utf-8"
    )
    with IdentityStore(":memory:") as store:
        with pytest.raises(ValueError, match="Unexpected column"):
            store.restore_human_decisions(bad_backup)


def test_apply_manual_overrides_after_rebuild_is_idempotent():
    from identity.store import apply_manual_overrides_after_rebuild

    ov = {
        "override_id": "ovr_01j00000000000000000000001",
        "action": "link",
        "entity_type": "player",
        "source_system": "whoscored",
        "source_id_type": "player_id",
        "source_scope": "global",
        "source_id": "42",
        "target_entity_id": None,
        "secondary_entity_id": None,
        "reason": "verified",
        "reviewer": "owner",
        "evidence_ref": "video",
        "decision_id": "dec_01j00000000000000000000001",
        "supersedes_override_id": None,
        "created_at": "2026-12-26T12:00:00",
    }
    with IdentityStore(":memory:") as store:
        assert apply_manual_overrides_after_rebuild(store, [ov]) == 1
        assert apply_manual_overrides_after_rebuild(store, [ov]) == 0
        row = store.con.execute(
            "SELECT override_id, decision_id FROM manual_override"
        ).fetchone()
        assert row == (ov["override_id"], ov["decision_id"])


def test_merge_entities_validates_existence_and_loop_circuit_breaker():
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=0.005) as store:
        fake_a = allocate_entity_id(EntityType.PLAYER)
        fake_b = allocate_entity_id(EntityType.PLAYER)
        with pytest.raises(KeyError, match="Unknown source entity_id"):
            store.merge_entities("r1", fake_a, fake_b)

    # Loop circuit breaker: even if each call passes proposed_merges_in_run=1,
    # the 2nd merge out of 250 entities reaches 2/250 = 0.8% > 0.5% and trips.
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=0.005) as store:
        refs = [
            SourceRefRecord(
                SourceRefKey("sofascore", "player_id", "global", str(i)),
                EntityType.PLAYER,
            )
            for i in range(250)
        ]
        # Make 2 cross-source targets so same-source veto doesn't fire first
        refs[0] = SourceRefRecord(
            SourceRefKey("fotmob", "player_id", "global", "f0"), EntityType.PLAYER
        )
        refs[1] = SourceRefRecord(
            SourceRefKey("fotmob", "player_id", "global", "f1"), EntityType.PLAYER
        )
        store.reconcile_source_refs("r0", refs)
        f0 = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = 'f0'"
        ).fetchone()[0]
        f1 = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = 'f1'"
        ).fetchone()[0]
        s2 = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '2'"
        ).fetchone()[0]
        s3 = store.con.execute(
            "SELECT entity_id FROM source_ref_current WHERE source_id = '3'"
        ).fetchone()[0]
        # 1/250 = 0.4% <= 0.5% -> allowed
        store.merge_entities("loop_run", f0, s2)
        # 2/250 = 0.8% > 0.5% -> MUST trip even without passing proposed_merges_in_run=2
        with pytest.raises(CircuitBreakerTripped):
            store.merge_entities("loop_run", f1, s3)


def test_review_item_restore_upgrades_open_to_resolved_without_overwriting(tmp_path: Path):
    import json

    backup_dir = tmp_path / "upgrade_backup"
    backup_dir.mkdir()
    with IdentityStore(":memory:") as store:
        rev_id = store.add_review_item(
            queue="player",
            entity_type=EntityType.PLAYER,
            reason_code="grey",
            run_id="r1",
        )
        row_cur = store.con.execute(
            "SELECT * FROM review_item WHERE review_item_id = ?", [rev_id]
        )
        cols = [d[0] for d in row_cur.description]
        rec = dict(zip(cols, row_cur.fetchone()))
        rec["created_at"] = rec["created_at"].isoformat()
        rec["status"] = "resolved_unlink"
        rec["resolution_decision_id"] = "dec_x"
        rec["reviewer"] = "owner"
        rec["resolution_note"] = "different people"
        rec["resolved_at"] = "2026-12-26T12:05:00"
        (backup_dir / "review_item.jsonl").write_text(
            json.dumps(rec) + "\n", encoding="utf-8"
        )
        res = store.restore_human_decisions(backup_dir)
        assert res["review_item"] == 1
        assert (
            store.con.execute(
                "SELECT status FROM review_item WHERE review_item_id = ?", [rev_id]
            ).fetchone()[0]
            == "resolved_unlink"
        )
        # Restoring an older 'open' row must NOT overwrite resolved_unlink
        rec["status"] = "open"
        (backup_dir / "review_item.jsonl").write_text(
            json.dumps(rec) + "\n", encoding="utf-8"
        )
        res2 = store.restore_human_decisions(backup_dir)
        assert res2["review_item"] == 0
        assert (
            store.con.execute(
                "SELECT status FROM review_item WHERE review_item_id = ?", [rev_id]
            ).fetchone()[0]
            == "resolved_unlink"
        )
