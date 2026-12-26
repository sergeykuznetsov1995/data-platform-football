"""Unit tests for P4b lifecycle operations: keep-older merge, split, redirects, manual overrides, and circuit breaker."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from identity.ids import EntityType, SourceRefKey, validate_entity_id
from identity.lifecycle import (
    apply_manual_override,
    enforce_manual_overrides,
    evaluate_run_circuit_breaker,
    get_manual_override_guards,
    merge_keep_older,
    split_entity,
    split_off_keys,
)
from identity.store import (
    CircuitBreakerTripped,
    IdentityStore,
    MergeCandidateMeta,
    SourceRefRecord,
    VetoViolationError,
    reconcile_cluster,
    verify_backbone_invariants,
)


def _create_entity(
    store: IdentityStore,
    key: SourceRefKey,
    *,
    entity_type: EntityType = EntityType.PLAYER,
    gender: str | None = "male",
    age_group: str | None = "senior",
    is_provisional: bool = False,
    name: str = "Player",
    created_at: datetime | None = None,
) -> str:
    eid, _ = reconcile_cluster(
        store,
        "init_run",
        entity_type,
        [SourceRefRecord(key, entity_type, canonical_name=name, gender=gender, age_group=age_group, is_provisional=is_provisional)],
        is_provisional=is_provisional,
        bypass_circuit_breaker=True,
    )
    if created_at is not None:
        store.con.execute("UPDATE entity SET created_at = ?, updated_at = ? WHERE entity_id = ?", [created_at, created_at, eid])
    return eid


def test_merge_keep_older_and_redirect_collapse_change_feed():
    t0 = datetime(2026, 12, 1, 10, 0, 0)
    t1 = t0 + timedelta(days=1)
    t2 = t0 + timedelta(days=2)

    k1 = SourceRefKey("sofascore", "player_id", "global", "1")
    k2 = SourceRefKey("fotmob", "player_id", "global", "2")
    k3 = SourceRefKey("whoscored", "player_id", "global", "3")

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        e1 = _create_entity(store, k1, created_at=t0, name="Older")
        e2 = _create_entity(store, k2, created_at=t1, name="Middle")
        e3 = _create_entity(store, k3, created_at=t2, name="Newer")

        # Merge e3 into e2 -> keeps older e2
        w1, l1, _ = merge_keep_older(store, "m1", e3, e2, reason="match_2_3", bypass_circuit_breaker=True)
        assert (w1, l1) == (e2, e3)

        # Merge e2 into e1 -> keeps oldest e1, collapses e3 -> e2 into e3 -> e1
        w2, l2, _ = merge_keep_older(store, "m2", e2, e1, reason="match_1_2", bypass_circuit_breaker=True)
        assert (w2, l2) == (e1, e2)

        assert store.resolve_redirect(e3) == e1
        assert store.resolve_redirect(e2) == e1
        redirects = dict(store.con.execute("SELECT old_entity_id, current_entity_id FROM redirect").fetchall())
        assert redirects == {e3: e1, e2: e1}

        events = store.con.execute(
            "SELECT event_type, old_entity_id, new_entity_id FROM change_feed ORDER BY event_type, old_entity_id"
        ).fetchall()
        assert ("redirect_collapse", e3, e1) in events
        assert ("merge", e2, e1) in events
        assert verify_backbone_invariants(store)["all_ok"] is True


def test_merge_keep_older_enforces_persisted_gender_and_age_vetoes():
    k1 = SourceRefKey("sofascore", "player_id", "global", "10")
    k2 = SourceRefKey("fotmob", "player_id", "global", "20")
    k3 = SourceRefKey("whoscored", "player_id", "global", "30")

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        e_male = _create_entity(store, k1, gender="male", age_group="senior")
        e_female = _create_entity(store, k2, gender="female", age_group="senior")
        e_u21 = _create_entity(store, k3, gender="male", age_group="u21")

        # Even with meta=None, persisted entity attributes block cross-gender and cross-age merges.
        with pytest.raises(VetoViolationError, match="gender_age_group_isolation"):
            merge_keep_older(store, "m_bad_g", e_male, e_female, bypass_circuit_breaker=True)
        with pytest.raises(VetoViolationError, match="gender_age_group_isolation"):
            merge_keep_older(store, "m_bad_a", e_male, e_u21, bypass_circuit_breaker=True)


def test_split_entity_and_split_off_keys_preserve_invariants_and_change_feed():
    k1 = SourceRefKey("sofascore", "player_id", "global", "1")
    k2 = SourceRefKey("fotmob", "player_id", "global", "2")
    k3 = SourceRefKey("whoscored", "player_id", "global", "3")

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        old_eid, _ = reconcile_cluster(
            store,
            "init",
            EntityType.PLAYER,
            [
                SourceRefRecord(k1, EntityType.PLAYER, canonical_name="A"),
                SourceRefRecord(k2, EntityType.PLAYER, canonical_name="A"),
                SourceRefRecord(k3, EntityType.PLAYER, canonical_name="B"),
            ],
            bypass_circuit_breaker=True,
        )

        # Incomplete partition must be rejected.
        with pytest.raises(ValueError, match="must partition all active keys"):
            split_entity(store, "s_bad", old_eid, [[k1], [k2]])

        res = split_off_keys(store, "s1", old_eid, [k3], reason="homonym_discovered")
        assert res.old_entity_id == old_eid
        assert len(res.new_entity_ids) == 2
        assert res.assertions_transferred == 3
        for new_eid in res.new_entity_ids:
            assert new_eid != old_eid
            assert validate_entity_id(new_eid, EntityType.PLAYER) is EntityType.PLAYER

        old_status = store.con.execute("SELECT status FROM entity WHERE entity_id = ?", [old_eid]).fetchone()[0]
        assert old_status == "split"

        cur_map = dict(
            store.con.execute("SELECT source_system, entity_id FROM source_ref_current").fetchall()
        )
        assert cur_map["sofascore"] == cur_map["fotmob"]
        assert cur_map["whoscored"] != cur_map["sofascore"]
        assert set(cur_map.values()) == set(res.new_entity_ids)

        split_events = store.con.execute(
            "SELECT old_entity_id, new_entity_id FROM change_feed WHERE event_type = 'split'"
        ).fetchall()
        assert len(split_events) == 2
        assert {r[0] for r in split_events} == {old_eid}
        assert {r[1] for r in split_events} == set(res.new_entity_ids)

        inv = verify_backbone_invariants(store)
        assert inv["all_ok"] is True
        assert inv["decision_coverage"] == 1.0
        assert inv["evidence_coverage"] == 1.0


def test_manual_overrides_block_model_and_are_idempotent():
    k1 = SourceRefKey("sofascore", "player_id", "global", "100")
    k2 = SourceRefKey("fotmob", "player_id", "global", "200")
    k3 = SourceRefKey("whoscored", "player_id", "global", "300")
    k4 = SourceRefKey("espn", "player_id", "global", "400")

    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        # Cluster k1 + k2, then human unlinks k2 -> system merge must be blocked.
        eid_12, _ = reconcile_cluster(
            store,
            "init",
            EntityType.PLAYER,
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            bypass_circuit_breaker=True,
        )
        ovr_un = apply_manual_override(
            store,
            action="unlink",
            entity_type=EntityType.PLAYER,
            key=k2,
            reason="two_brothers",
            reviewer="owner",
        )
        assert ovr_un.mutated is True
        assert len(ovr_un.result_entity_ids) == 2
        new_k2_eid = ovr_un.result_entity_ids[1]

        with pytest.raises(VetoViolationError, match="manual_override_cannot_link"):
            merge_keep_older(store, "auto_retry", eid_12, new_k2_eid, actor="system", bypass_circuit_breaker=True)

        # Provisional promotion
        e_prov = _create_entity(store, k3, is_provisional=True)
        ovr_prom = apply_manual_override(
            store,
            action="promote_provisional",
            entity_type=EntityType.PLAYER,
            target_entity_id=e_prov,
            reason="confirmed_debut",
            reviewer="owner",
        )
        assert ovr_prom.mutated is True
        assert store.con.execute("SELECT status, is_provisional FROM entity WHERE entity_id = ?", [e_prov]).fetchone() == (
            "active",
            False,
        )

        # Force split on a 2-key entity
        eid_fs, _ = reconcile_cluster(
            store,
            "init2",
            EntityType.PLAYER,
            [
                SourceRefRecord(k4, EntityType.PLAYER),
                SourceRefRecord(SourceRefKey("fbref", "player_id", "global", "fb400"), EntityType.PLAYER),
            ],
            bypass_circuit_breaker=True,
        )
        kf = SourceRefKey("fbref", "player_id", "global", "fb400")
        ovr_fs = apply_manual_override(
            store,
            action="force_split",
            entity_type=EntityType.PLAYER,
            target_entity_id=eid_fs,
            split_groups=[[k4], [kf]],
            reason="father_son",
            reviewer="owner",
        )
        assert ovr_fs.mutated is True
        assert len(ovr_fs.result_entity_ids) == 2
        guards = get_manual_override_guards(store)
        assert (k4, kf) in guards.blocked_key_pairs or (kf, k4) in guards.blocked_key_pairs

        # Re-enforcing manual overrides is strictly idempotent (0 mutations).
        eff = enforce_manual_overrides(store, "replay_run")
        assert eff["reapplied"] == 0

        # Circuit breaker passes when guards are respected.
        cb = evaluate_run_circuit_breaker(store, "replay_run", pre_existing_active_entities=10)
        assert cb.ok is True


def test_run_circuit_breaker_trips_on_merge_share_and_veto_violations():
    with IdentityStore(":memory:", circuit_breaker_max_merge_share=1.0) as store:
        eids = [
            _create_entity(store, SourceRefKey("sofascore" if i % 2 == 0 else "fotmob", "player_id", "global", str(i)))
            for i in range(10)
        ]
        merge_keep_older(store, "big_merge", eids[0], eids[1], bypass_circuit_breaker=True)

        # 1/10 = 10% > 0.5% -> trips!
        with pytest.raises(CircuitBreakerTripped, match="existing_entity_merge_share"):
            evaluate_run_circuit_breaker(
                store,
                "big_merge",
                pre_existing_active_entities=10,
                max_existing_merge_share=0.005,
            )

        # Cannot-link violation -> trips!
        with pytest.raises(CircuitBreakerTripped, match="cannot_link_violations"):
            evaluate_run_circuit_breaker(
                store,
                "clean_run",
                pre_existing_active_entities=100,
                cannot_link_violations=1,
            )

        # DOB conflict violation -> trips!
        with pytest.raises(CircuitBreakerTripped, match="dob_conflict_violations"):
            evaluate_run_circuit_breaker(
                store,
                "clean_run",
                pre_existing_active_entities=100,
                dob_conflict_violations=2,
            )


def test_apply_manual_override_invalid_target_leaves_no_dangling_rows():
    with IdentityStore(":memory:") as store:
        with pytest.raises(KeyError, match="Unknown target_entity_id"):
            apply_manual_override(
                store,
                action="promote_provisional",
                entity_type=EntityType.PLAYER,
                target_entity_id="plr_01000000000000000000000000",
                reason="bad_target",
                reviewer="owner",
            )
        assert store.con.execute("SELECT COUNT(*) FROM manual_override").fetchone()[0] == 0
        assert store.con.execute("SELECT COUNT(*) FROM decision_log").fetchone()[0] == 0

        # Non-active ('split') entity rejected upfront with 0 dangling audit rows
        k1 = SourceRefKey("sofascore", "player_id", "global", "701")
        k2 = SourceRefKey("fotmob", "player_id", "global", "702")
        old_eid, _ = reconcile_cluster(
            store, "init_s", EntityType.PLAYER,
            [SourceRefRecord(k1, EntityType.PLAYER), SourceRefRecord(k2, EntityType.PLAYER)],
            bypass_circuit_breaker=True,
        )
        split_res = split_off_keys(store, "sp_s", old_eid, [k2])
        pre_dl = store.con.execute("SELECT COUNT(*) FROM decision_log").fetchone()[0]
        with pytest.raises(ValueError, match="non-linkable status 'split'"):
            apply_manual_override(
                store,
                action="link",
                entity_type=EntityType.PLAYER,
                target_entity_id=old_eid,
                secondary_entity_id=split_res.new_entity_ids[0],
                reason="bad_split_target",
                reviewer="owner",
            )
        assert store.con.execute("SELECT COUNT(*) FROM manual_override").fetchone()[0] == 0
        assert store.con.execute("SELECT COUNT(*) FROM decision_log").fetchone()[0] == pre_dl
