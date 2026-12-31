"""Lifecycle operations for iceberg.identity.*: keep-older merge, split, manual overrides, and circuit breaker (P4b #2888).

All mutations flow through IdentityStore (DuckDB) with append-only decision_log,
source_ref_assertion, manual_override, and change_feed. Existing P0-P4a APIs are unchanged.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Sequence

from ulid import ULID

from identity.ids import EntityType, SourceRefKey, allocate_entity_id, validate_entity_id
from identity.staff_models import verify_p4a_invariants
from identity.store import (
    CircuitBreakerTripped,
    IdentityStore,
    MergeCandidateMeta,
    VetoViolationError,
    record_evidence,
    verify_backbone_invariants,
)

MANUAL_OVERRIDE_ACTIONS: tuple[str, ...] = (
    "link",
    "unlink",
    "force_split",
    "promote_provisional",
)


@dataclass(frozen=True)
class SplitResult:
    old_entity_id: str
    new_entity_ids: tuple[str, ...]
    decision_id: str
    assertions_transferred: int


@dataclass(frozen=True)
class ManualOverrideGuards:
    """Active constraints derived from append-only manual_override + decision_log."""

    pinned_links: dict[SourceRefKey, str] = field(default_factory=dict)
    blocked_key_pairs: frozenset[tuple[SourceRefKey, SourceRefKey]] = field(default_factory=frozenset)
    blocked_key_entities: frozenset[tuple[SourceRefKey, str]] = field(default_factory=frozenset)


@dataclass(frozen=True)
class ManualOverrideResult:
    override_id: str
    decision_id: str
    action: str
    mutated: bool
    result_entity_ids: tuple[str, ...]


@dataclass(frozen=True)
class CircuitBreakerReport:
    ok: bool
    run_id: str
    pre_existing_active_entities: int
    system_merges_in_run: int
    human_merges_in_run: int
    existing_merge_share: float
    max_existing_merge_share: float
    cannot_link_violations: int
    dob_conflict_violations: int
    manual_guard_violations: int
    backbone_invariants_ok: bool
    p4a_unconfirmed_dob_links: int
    violations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "run_id": self.run_id,
            "pre_existing_active_entities": self.pre_existing_active_entities,
            "system_merges_in_run": self.system_merges_in_run,
            "human_merges_in_run": self.human_merges_in_run,
            "existing_merge_share": round(self.existing_merge_share, 8),
            "max_existing_merge_share": self.max_existing_merge_share,
            "cannot_link_violations": self.cannot_link_violations,
            "dob_conflict_violations": self.dob_conflict_violations,
            "manual_guard_violations": self.manual_guard_violations,
            "backbone_invariants_ok": self.backbone_invariants_ok,
            "p4a_unconfirmed_dob_links": self.p4a_unconfirmed_dob_links,
            "violations": list(self.violations),
        }


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _next_monotonic_ts(
    store: IdentityStore,
    table: str,
    ts_col: str,
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> datetime:
    """Return a UTC-naive timestamp strictly greater than any existing matching timestamp."""
    now = _utcnow_naive()
    sql = f"SELECT MAX({ts_col}) FROM {table}"
    if where_sql:
        sql += f" WHERE {where_sql}"
    prev = store.con.execute(sql, list(params)).fetchone()[0]
    if prev is None:
        return now
    if isinstance(prev, str):
        prev_dt = datetime.fromisoformat(prev.replace("Z", "+00:00")).replace(tzinfo=None)
    else:
        prev_dt = prev.replace(tzinfo=None) if getattr(prev, "tzinfo", None) is not None else prev
    if prev_dt >= now:
        return prev_dt + timedelta(microseconds=1)
    return now


def parse_source_ref_token(token: str) -> SourceRefKey:
    """Parse 'source_system:source_id_type:source_scope:source_id' preserving colons in source_id."""
    parts = str(token).split(":", 3)
    if len(parts) != 4:
        raise ValueError(f"Invalid SourceRefKey token (expected 4 colon-separated parts): {token!r}")
    return SourceRefKey(parts[0], parts[1], parts[2], parts[3])


def _canonical_pair(a: SourceRefKey, b: SourceRefKey) -> tuple[SourceRefKey, SourceRefKey]:
    return (a, b) if a <= b else (b, a)


def _active_keys_for_entity(store: IdentityStore, entity_id: str) -> list[dict[str, Any]]:
    rows = store.con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id,
               assertion_id, entity_type, confidence_tier, calibrated_probability
        FROM source_ref_current
        WHERE entity_id = ?
        ORDER BY source_system, source_id_type, source_scope, source_id
        """,
        [entity_id],
    ).fetchall()
    return [
        {
            "key": SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])),
            "assertion_id": str(r[4]),
            "entity_type": str(r[5]),
            "confidence_tier": str(r[6]),
            "calibrated_probability": r[7],
        }
        for r in rows
    ]


def _emit_change_feed(
    store: IdentityStore,
    *,
    run_id: str,
    event_type: str,
    entity_type: str,
    decision_id: str,
    old_entity_id: str | None = None,
    new_entity_id: str | None = None,
    payload: dict[str, Any] | None = None,
    emitted_at: datetime | None = None,
) -> str:
    event_id = f"chg_{str(ULID()).lower()}"
    ts = emitted_at or _utcnow_naive()
    store.con.execute(
        """
        INSERT INTO change_feed (
            event_id, run_id, event_type, entity_type, old_entity_id, new_entity_id,
            decision_id, payload_json, emitted_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            event_id,
            run_id,
            event_type,
            entity_type,
            old_entity_id,
            new_entity_id,
            decision_id,
            json.dumps(payload, ensure_ascii=False, sort_keys=True) if payload is not None else None,
            ts,
        ],
    )
    return event_id


def _load_entity_row(store: IdentityStore, entity_id: str) -> dict[str, Any] | None:
    row = store.con.execute(
        """
        SELECT entity_id, entity_type, status, merged_into_id, canonical_name,
               gender, age_group, country_code, is_provisional, created_run_id,
               created_at, updated_at
        FROM entity
        WHERE entity_id = ?
        """,
        [entity_id],
    ).fetchone()
    if row is None:
        return None
    return {
        "entity_id": str(row[0]),
        "entity_type": str(row[1]),
        "status": str(row[2]),
        "merged_into_id": row[3],
        "canonical_name": row[4],
        "gender": row[5],
        "age_group": row[6],
        "country_code": row[7],
        "is_provisional": bool(row[8]),
        "created_run_id": str(row[9]),
        "created_at": row[10],
        "updated_at": row[11],
    }


def _latest_assertion_for_key(store: IdentityStore, key: SourceRefKey) -> dict[str, Any] | None:
    row = store.con.execute(
        """
        SELECT assertion_id, entity_id, entity_type, status, confidence_tier,
               link_method, calibrated_probability, asserted_at
        FROM source_ref_assertion
        WHERE source_system = ?
          AND source_id_type = ?
          AND source_scope = ?
          AND source_id = ?
        ORDER BY asserted_at DESC, assertion_id DESC
        LIMIT 1
        """,
        [key.source_system, key.source_id_type, key.source_scope, key.source_id],
    ).fetchone()
    if row is None:
        return None
    return {
        "assertion_id": str(row[0]),
        "entity_id": str(row[1]),
        "entity_type": str(row[2]),
        "status": str(row[3]),
        "confidence_tier": str(row[4]),
        "link_method": str(row[5]),
        "calibrated_probability": row[6],
        "asserted_at": row[7],
    }


def get_manual_override_guards(store: IdentityStore) -> ManualOverrideGuards:
    """Compute effective manual pins and cannot-link guards from append-only history."""
    rows = store.con.execute(
        """
        SELECT o.override_id, o.action, o.entity_type,
               o.source_system, o.source_id_type, o.source_scope, o.source_id,
               o.target_entity_id, o.secondary_entity_id, o.decision_id,
               o.created_at, d.details_json
        FROM manual_override AS o
        LEFT JOIN decision_log AS d
            ON d.decision_id = o.decision_id
        ORDER BY o.created_at ASC, o.override_id ASC
        """
    ).fetchall()

    pinned_links: dict[SourceRefKey, str] = {}
    blocked_pairs: set[tuple[SourceRefKey, SourceRefKey]] = set()
    blocked_entities: set[tuple[SourceRefKey, str]] = set()

    for r in rows:
        action = str(r[1])
        src_sys, src_type, src_scope, src_id = r[3], r[4], r[5], r[6]
        target_eid = str(r[7]) if r[7] else None
        details_raw = r[11]
        details: dict[str, Any] = {}
        if details_raw:
            try:
                details = json.loads(str(details_raw))
            except json.JSONDecodeError:
                details = {}

        key = (
            SourceRefKey(str(src_sys), str(src_type), str(src_scope), str(src_id))
            if src_sys and src_type and src_scope and src_id
            else None
        )

        if action == "link":
            if key is not None and target_eid is not None:
                live_tgt = store.resolve_redirect(target_eid)
                pinned_links[key] = live_tgt
                blocked_entities.discard((key, live_tgt))
                blocked_entities.discard((key, target_eid))
                # If human explicitly re-linked key to an entity, drop any pair block with that entity's current siblings
                for item in _active_keys_for_entity(store, live_tgt):
                    if item["key"] != key:
                        blocked_pairs.discard(_canonical_pair(key, item["key"]))
            elif details.get("linked_key_pairs"):
                for pair_raw in details["linked_key_pairs"]:
                    if len(pair_raw) == 2:
                        ka = parse_source_ref_token(pair_raw[0])
                        kb = parse_source_ref_token(pair_raw[1])
                        blocked_pairs.discard(_canonical_pair(ka, kb))

        elif action == "unlink":
            if key is not None:
                pinned_links.pop(key, None)
                if target_eid:
                    blocked_entities.add((key, target_eid))
                    blocked_entities.add((key, store.resolve_redirect(target_eid)))
                sibling_tokens = details.get("unlinked_from_keys") or []
                for tok in sibling_tokens:
                    sk = parse_source_ref_token(tok)
                    if sk != key:
                        blocked_pairs.add(_canonical_pair(key, sk))

        elif action == "force_split":
            groups_raw = details.get("split_groups") or []
            parsed_groups: list[list[SourceRefKey]] = [
                [parse_source_ref_token(tok) for tok in grp]
                for grp in groups_raw
                if grp
            ]
            for gi in range(len(parsed_groups)):
                for gk in parsed_groups[gi]:
                    pinned_links.pop(gk, None)
                    if target_eid:
                        blocked_entities.add((gk, target_eid))
                for gj in range(gi + 1, len(parsed_groups)):
                    for ka in parsed_groups[gi]:
                        for kb in parsed_groups[gj]:
                            if ka != kb:
                                blocked_pairs.add(_canonical_pair(ka, kb))

    return ManualOverrideGuards(
        pinned_links=pinned_links,
        blocked_key_pairs=frozenset(blocked_pairs),
        blocked_key_entities=frozenset(blocked_entities),
    )


def merge_keep_older(
    store: IdentityStore,
    run_id: str,
    entity_a: str,
    entity_b: str,
    *,
    reason: str = "verified_match",
    meta: MergeCandidateMeta | None = None,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
    actor: str = "system",
    bypass_circuit_breaker: bool = False,
    proposed_merges_in_run: int = 1,
) -> tuple[str, str, str]:
    """Merge two live entities keeping the older ID (created_at ASC, entity_id ASC).

    - Automatically enforces persisted entity.gender / entity.age_group isolation.
    - Blocks automatic system merges that violate manual unlink/force_split guards.
    - Collapses redirect chains and emits change_feed 'redirect_collapse' events.
    """
    live_a = store.resolve_redirect(entity_a)
    live_b = store.resolve_redirect(entity_b)
    if live_a == live_b:
        raise ValueError(f"Entities already resolve to same live ID {live_a!r}")

    row_a = _load_entity_row(store, live_a)
    row_b = _load_entity_row(store, live_b)
    if row_a is None:
        raise KeyError(f"Unknown entity_id: {live_a!r}")
    if row_b is None:
        raise KeyError(f"Unknown entity_id: {live_b!r}")

    ordered = sorted((row_a, row_b), key=lambda r: (r["created_at"], r["entity_id"]))
    winner, loser = ordered[0], ordered[1]
    winner_id = winner["entity_id"]
    loser_id = loser["entity_id"]

    base_meta = meta or MergeCandidateMeta()
    eff_meta = MergeCandidateMeta(
        cannot_link=base_meta.cannot_link,
        left_gender=base_meta.left_gender if base_meta.left_gender is not None else loser["gender"],
        right_gender=base_meta.right_gender if base_meta.right_gender is not None else winner["gender"],
        left_age_group=base_meta.left_age_group if base_meta.left_age_group is not None else loser["age_group"],
        right_age_group=base_meta.right_age_group if base_meta.right_age_group is not None else winner["age_group"],
        left_dob=base_meta.left_dob,
        right_dob=base_meta.right_dob,
        left_dob_source_field=base_meta.left_dob_source_field,
        right_dob_source_field=base_meta.right_dob_source_field,
        left_clubelo_key=base_meta.left_clubelo_key,
        right_clubelo_key=base_meta.right_clubelo_key,
        match_signatures_count=base_meta.match_signatures_count,
        same_source_duplicate_override=base_meta.same_source_duplicate_override,
    )

    if actor == "system":
        guards = get_manual_override_guards(store)
        loser_keys = [x["key"] for x in _active_keys_for_entity(store, loser_id)]
        winner_keys = [x["key"] for x in _active_keys_for_entity(store, winner_id)]
        for lk in loser_keys:
            if (lk, winner_id) in guards.blocked_key_entities:
                raise VetoViolationError(
                    "manual_override_cannot_link",
                    f"Manual override forbids merging {lk.as_token()} into {winner_id}",
                )
            for wk in winner_keys:
                if _canonical_pair(lk, wk) in guards.blocked_key_pairs:
                    raise VetoViolationError(
                        "manual_override_cannot_link",
                        f"Manual override forbids merging {lk.as_token()} with {wk.as_token()}",
                    )
        for wk in winner_keys:
            if (wk, loser_id) in guards.blocked_key_entities:
                raise VetoViolationError(
                    "manual_override_cannot_link",
                    f"Manual override forbids merging {wk.as_token()} with {loser_id}",
                )

    pre_collapsed = [
        str(r[0])
        for r in store.con.execute(
            "SELECT old_entity_id FROM redirect WHERE current_entity_id = ?",
            [loser_id],
        ).fetchall()
    ]

    dec_id = store.merge_entities(
        run_id,
        loser_id,
        winner_id,
        reason=reason,
        meta=eff_meta,
        policy_version=policy_version,
        algorithm_version=algorithm_version,
        actor=actor,
        bypass_circuit_breaker=bypass_circuit_breaker,
        proposed_merges_in_run=proposed_merges_in_run,
    )

    if pre_collapsed:
        now = _utcnow_naive()
        for old_eid in sorted(pre_collapsed):
            _emit_change_feed(
                store,
                run_id=run_id,
                event_type="redirect_collapse",
                entity_type=winner["entity_type"],
                old_entity_id=old_eid,
                new_entity_id=winner_id,
                decision_id=dec_id,
                payload={"collapsed_via": loser_id, "reason": reason},
                emitted_at=now,
            )

    return winner_id, loser_id, dec_id


def split_entity(
    store: IdentityStore,
    run_id: str,
    entity_id: str,
    split_groups: Sequence[Sequence[SourceRefKey]],
    *,
    reason: str = "split_distinct_entities",
    actor: str = "system",
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
    group_names: Sequence[str | None] | None = None,
) -> SplitResult:
    """Split a live entity into >= 2 brand-new ULID entities, transferring all active assertions."""
    live_id = store.resolve_redirect(entity_id)
    ent = _load_entity_row(store, live_id)
    if ent is None:
        raise KeyError(f"Unknown entity_id: {live_id!r}")
    if ent["status"] not in ("active", "provisional"):
        raise ValueError(f"Entity {live_id!r} has non-splittable status {ent['status']!r}")

    if len(split_groups) < 2:
        raise ValueError("split_entity requires at least 2 groups")
    if group_names is not None and len(group_names) != len(split_groups):
        raise ValueError("group_names length must match split_groups length")

    active_rows = _active_keys_for_entity(store, live_id)
    active_by_key = {item["key"]: item for item in active_rows}

    normalized_groups: list[list[SourceRefKey]] = []
    seen_keys: set[SourceRefKey] = set()
    for grp in split_groups:
        if not grp:
            raise ValueError("split_entity groups must all be non-empty")
        dedup_grp = sorted(set(grp))
        for k in dedup_grp:
            if k in seen_keys:
                raise ValueError(f"Duplicate key across split groups: {k.as_token()}")
            if k not in active_by_key:
                raise ValueError(
                    f"Key {k.as_token()} is not currently active on entity {live_id!r}"
                )
            seen_keys.add(k)
        normalized_groups.append(dedup_grp)

    missing = set(active_by_key.keys()) - seen_keys
    if missing:
        missing_tokens = sorted(k.as_token() for k in missing)
        raise ValueError(
            f"split_groups must partition all active keys on {live_id!r}; missing: {missing_tokens}"
        )

    etype = EntityType(ent["entity_type"]).value
    now = _next_monotonic_ts(
        store,
        "source_ref_assertion",
        "asserted_at",
        "entity_id = ?",
        [live_id],
    )

    new_ids: list[str] = []
    for _ in normalized_groups:
        new_ids.append(allocate_entity_id(etype))

    serialized_groups = [[k.as_token() for k in grp] for grp in normalized_groups]
    ev_source = "manual" if actor != "system" else "lifecycle_split"
    transferred = 0

    store.con.execute("BEGIN TRANSACTION")
    try:
        split_dec_id = store._append_decision(
            action="split",
            entity_type=etype,
            reason_code=reason,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            actor=actor,
            subject_entity_id=live_id,
            target_entity_id=None,
            details={
                "old_entity_id": live_id,
                "new_entity_ids": new_ids,
                "split_groups": serialized_groups,
            },
            decided_at=now,
        )

        # Mark original entity split (never deleted, never reused, no redirect since 1 -> N)
        store.con.execute(
            """
            UPDATE entity
            SET status = 'split', updated_at = ?
            WHERE entity_id = ?
            """,
            [now, live_id],
        )

        record_evidence(
            store,
            candidate_pair_id=split_dec_id,
            evidence_source=ev_source,
            evidence_type="entity_split",
            supports_link=True,
            weight=1.0,
            payload={"old_entity_id": live_id, "new_entity_ids": new_ids, "reason": reason},
            recorded_at=now,
        )

        for idx, (new_eid, grp) in enumerate(zip(new_ids, normalized_groups)):
            grp_name = group_names[idx] if group_names is not None else ent["canonical_name"]
            store.con.execute(
                """
                INSERT INTO entity (
                    entity_id, entity_type, status, merged_into_id, canonical_name,
                    gender, age_group, country_code, is_provisional,
                    created_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    new_eid,
                    etype,
                    "provisional" if ent["is_provisional"] else "active",
                    grp_name,
                    ent["gender"],
                    ent["age_group"],
                    ent["country_code"],
                    ent["is_provisional"],
                    run_id,
                    now,
                    now,
                ],
            )
            for k in grp:
                prev = active_by_key[k]
                ast_ts = _next_monotonic_ts(
                    store,
                    "source_ref_assertion",
                    "asserted_at",
                    "source_system = ? AND source_id_type = ? AND source_scope = ? AND source_id = ?",
                    [k.source_system, k.source_id_type, k.source_scope, k.source_id],
                )
                store._append_assertion(
                    key=k,
                    entity_id=new_eid,
                    entity_type=etype,
                    status="active",
                    confidence_tier="A" if actor != "system" else prev["confidence_tier"],
                    link_method="split_transfer",
                    calibrated_probability=prev["calibrated_probability"],
                    decision_id=split_dec_id,
                    supersedes_assertion_id=prev["assertion_id"],
                    run_id=run_id,
                    asserted_at=ast_ts,
                )
                transferred += 1

            _emit_change_feed(
                store,
                run_id=run_id,
                event_type="split",
                entity_type=etype,
                old_entity_id=live_id,
                new_entity_id=new_eid,
                decision_id=split_dec_id,
                payload={"reason": reason, "source_refs": [k.as_token() for k in grp]},
                emitted_at=now,
            )

        store.con.execute("COMMIT")
    except Exception:
        store.con.execute("ROLLBACK")
        raise

    return SplitResult(
        old_entity_id=live_id,
        new_entity_ids=tuple(new_ids),
        decision_id=split_dec_id,
        assertions_transferred=transferred,
    )


def split_off_keys(
    store: IdentityStore,
    run_id: str,
    entity_id: str,
    detach_keys: Sequence[SourceRefKey],
    *,
    reason: str = "split_detached_keys",
    actor: str = "system",
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
) -> SplitResult:
    """Convenience wrapper splitting detach_keys off into a new entity while keeping the rest together."""
    live_id = store.resolve_redirect(entity_id)
    active_keys = [item["key"] for item in _active_keys_for_entity(store, live_id)]
    detach_set = set(detach_keys)
    remaining = [k for k in active_keys if k not in detach_set]
    if not detach_set or not remaining:
        raise ValueError("split_off_keys requires both non-empty detach_keys and remaining keys")
    return split_entity(
        store,
        run_id,
        live_id,
        [remaining, sorted(detach_set)],
        reason=reason,
        actor=actor,
        policy_version=policy_version,
        algorithm_version=algorithm_version,
    )


def _apply_override_effect(
    store: IdentityStore,
    *,
    action: str,
    entity_type: str,
    reason: str,
    reviewer: str,
    dec_id: str,
    run_id: str,
    policy_version: str,
    algorithm_version: str,
    key: SourceRefKey | None,
    target_entity_id: str | None,
    secondary_entity_id: str | None,
    split_groups: Sequence[Sequence[SourceRefKey]] | None,
    unlinked_from_keys: Sequence[SourceRefKey] = (),
) -> tuple[bool, tuple[str, ...]]:
    """Apply the entity-state effect of one manual override idempotently."""
    mutated = False
    result_ids: tuple[str, ...] = ()

    if action == "link":
        if target_entity_id is None:
            raise ValueError("manual_override action='link' requires target_entity_id")
        tgt_live = store.resolve_redirect(target_entity_id)
        if secondary_entity_id is not None:
            sec_live = store.resolve_redirect(secondary_entity_id)
            if sec_live != tgt_live:
                # Merge keeping target_entity_id when explicitly chosen by human.
                store.merge_entities(
                    run_id,
                    sec_live,
                    tgt_live,
                    reason=f"manual_link:{reason}",
                    meta=MergeCandidateMeta(same_source_duplicate_override=True),
                    policy_version=policy_version,
                    algorithm_version=algorithm_version,
                    actor=reviewer,
                    bypass_circuit_breaker=True,
                )
                mutated = True
            result_ids = (tgt_live,)
        elif key is not None:
            latest = _latest_assertion_for_key(store, key)
            if (
                latest is None
                or latest["status"] != "active"
                or store.resolve_redirect(latest["entity_id"]) != tgt_live
            ):
                ent = _load_entity_row(store, tgt_live)
                if ent is None:
                    raise KeyError(f"Unknown target_entity_id: {tgt_live!r}")
                ts = _next_monotonic_ts(
                    store,
                    "source_ref_assertion",
                    "asserted_at",
                    "source_system = ? AND source_id_type = ? AND source_scope = ? AND source_id = ?",
                    [key.source_system, key.source_id_type, key.source_scope, key.source_id],
                )
                store._append_assertion(
                    key=key,
                    entity_id=tgt_live,
                    entity_type=entity_type,
                    status="active",
                    confidence_tier="A",
                    link_method="manual_override_link",
                    calibrated_probability=1.0,
                    decision_id=dec_id,
                    supersedes_assertion_id=latest["assertion_id"] if latest else None,
                    run_id=run_id,
                    asserted_at=ts,
                )
                record_evidence(
                    store,
                    candidate_pair_id=dec_id,
                    evidence_source="manual",
                    evidence_type="manual_override_link",
                    supports_link=True,
                    weight=1.0,
                    payload={"source_ref": key.as_token(), "target_entity_id": tgt_live, "reason": reason},
                    recorded_at=ts,
                )
                mutated = True
            result_ids = (tgt_live,)
        else:
            raise ValueError("manual_override action='link' requires key or secondary_entity_id")

    elif action == "unlink":
        if key is None:
            raise ValueError("manual_override action='unlink' requires key")
        latest = _latest_assertion_for_key(store, key)
        if latest is not None and latest["status"] == "active":
            cur_eid = store.resolve_redirect(latest["entity_id"])
            cur_keys = [x["key"] for x in _active_keys_for_entity(store, cur_eid)]
            blocked_siblings = set(unlinked_from_keys)
            shares_blocked_sibling = bool(blocked_siblings & set(cur_keys))
            matches_target = target_entity_id is None or cur_eid == store.resolve_redirect(target_entity_id)
            if len(cur_keys) > 1 and (shares_blocked_sibling or (not blocked_siblings and matches_target)):
                ent = _load_entity_row(store, cur_eid)
                new_eid = allocate_entity_id(entity_type)
                ts = _next_monotonic_ts(
                    store,
                    "source_ref_assertion",
                    "asserted_at",
                    "source_system = ? AND source_id_type = ? AND source_scope = ? AND source_id = ?",
                    [key.source_system, key.source_id_type, key.source_scope, key.source_id],
                )
                store.con.execute(
                    """
                    INSERT INTO entity (
                        entity_id, entity_type, status, merged_into_id, canonical_name,
                        gender, age_group, country_code, is_provisional,
                        created_run_id, created_at, updated_at
                    ) VALUES (?, ?, 'active', NULL, ?, ?, ?, ?, FALSE, ?, ?, ?)
                    """,
                    [
                        new_eid,
                        entity_type,
                        ent["canonical_name"] if ent else None,
                        ent["gender"] if ent else None,
                        ent["age_group"] if ent else None,
                        ent["country_code"] if ent else None,
                        run_id,
                        ts,
                        ts,
                    ],
                )
                store._append_assertion(
                    key=key,
                    entity_id=new_eid,
                    entity_type=entity_type,
                    status="active",
                    confidence_tier="A",
                    link_method="manual_override_unlink",
                    calibrated_probability=1.0,
                    decision_id=dec_id,
                    supersedes_assertion_id=latest["assertion_id"],
                    run_id=run_id,
                    asserted_at=ts,
                )
                record_evidence(
                    store,
                    candidate_pair_id=dec_id,
                    evidence_source="manual",
                    evidence_type="manual_override_unlink",
                    supports_link=True,
                    weight=1.0,
                    payload={"source_ref": key.as_token(), "unlinked_from": cur_eid, "new_entity_id": new_eid},
                    recorded_at=ts,
                )
                mutated = True
                result_ids = (cur_eid, new_eid)
            else:
                result_ids = (cur_eid,)

    elif action == "force_split":
        if not split_groups or len(split_groups) < 2:
            raise ValueError("manual_override action='force_split' requires >= 2 split_groups")
        # Determine which live entity currently holds keys from >= 2 different groups
        group_owners: dict[int, set[str]] = {}
        all_owners: set[str] = set()
        for idx, grp in enumerate(split_groups):
            owners: set[str] = set()
            for k in grp:
                latest = _latest_assertion_for_key(store, k)
                if latest is not None and latest["status"] == "active":
                    owners.add(store.resolve_redirect(latest["entity_id"]))
            group_owners[idx] = owners
            all_owners |= owners

        # If target_entity_id is still active and matches, split it directly.
        live_target = store.resolve_redirect(target_entity_id) if target_entity_id else None
        ent_target = _load_entity_row(store, live_target) if live_target else None
        if (
            live_target is not None
            and ent_target is not None
            and ent_target["status"] in ("active", "provisional")
        ):
            res = split_entity(
                store,
                run_id,
                live_target,
                split_groups,
                reason=f"manual_force_split:{reason}",
                actor=reviewer,
                policy_version=policy_version,
                algorithm_version=algorithm_version,
            )
            mutated = True
            result_ids = res.new_entity_ids
        else:
            # Check if groups are already separated across distinct entities (idempotent no-op).
            overlap_exists = False
            for gi in range(len(split_groups)):
                for gj in range(gi + 1, len(split_groups)):
                    if group_owners[gi] & group_owners[gj]:
                        overlap_exists = True
                        break
            if overlap_exists:
                # Re-split any shared live entity holding keys from multiple groups.
                shared_eids = set()
                for gi in range(len(split_groups)):
                    for gj in range(gi + 1, len(split_groups)):
                        shared_eids |= (group_owners[gi] & group_owners[gj])
                created_ids: list[str] = []
                for seid in sorted(shared_eids):
                    active_here = {x["key"] for x in _active_keys_for_entity(store, seid)}
                    sub_groups = [
                        [k for k in grp if k in active_here]
                        for grp in split_groups
                    ]
                    sub_groups = [g for g in sub_groups if g]
                    assigned = {k for g in sub_groups for k in g}
                    leftovers = sorted(active_here - assigned)
                    if leftovers:
                        sub_groups.append(leftovers)
                    if len(sub_groups) >= 2:
                        res = split_entity(
                            store,
                            run_id,
                            seid,
                            sub_groups,
                            reason=f"manual_force_split:{reason}",
                            actor=reviewer,
                            policy_version=policy_version,
                            algorithm_version=algorithm_version,
                        )
                        mutated = True
                        created_ids.extend(res.new_entity_ids)
                result_ids = tuple(created_ids)
            else:
                result_ids = tuple(sorted(all_owners))

    elif action == "promote_provisional":
        if target_entity_id is None:
            raise ValueError("manual_override action='promote_provisional' requires target_entity_id")
        live_tgt = store.resolve_redirect(target_entity_id)
        ent = _load_entity_row(store, live_tgt)
        if ent is None:
            raise KeyError(f"Unknown target_entity_id: {live_tgt!r}")
        if ent["status"] == "provisional" or ent["is_provisional"]:
            ts = _utcnow_naive()
            store.con.execute(
                """
                UPDATE entity
                SET status = 'active', is_provisional = FALSE, updated_at = ?
                WHERE entity_id = ?
                """,
                [ts, live_tgt],
            )
            _emit_change_feed(
                store,
                run_id=run_id,
                event_type="status_change",
                entity_type=entity_type,
                old_entity_id=live_tgt,
                new_entity_id=live_tgt,
                decision_id=dec_id,
                payload={"from_status": ent["status"], "to_status": "active", "reason": reason},
                emitted_at=ts,
            )
            mutated = True
        result_ids = (live_tgt,)
    else:
        raise ValueError(f"Unsupported manual_override action: {action!r}")

    return mutated, result_ids


def apply_manual_override(
    store: IdentityStore,
    *,
    action: str,
    entity_type: EntityType | str,
    reason: str,
    reviewer: str,
    key: SourceRefKey | None = None,
    target_entity_id: str | None = None,
    secondary_entity_id: str | None = None,
    split_groups: Sequence[Sequence[SourceRefKey]] | None = None,
    evidence_ref: str | None = None,
    run_id: str = "manual",
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
    override_id: str | None = None,
    decision_id: str | None = None,
    created_at: datetime | str | None = None,
) -> ManualOverrideResult:
    """Record an append-only manual_override and apply its canonical effect via decision_log."""
    if action not in MANUAL_OVERRIDE_ACTIONS:
        raise ValueError(f"Unsupported manual_override action {action!r}; expected {MANUAL_OVERRIDE_ACTIONS}")
    if not reviewer or not reviewer.strip():
        raise ValueError("manual_override requires a non-empty reviewer")
    if not reason or not reason.strip():
        raise ValueError("manual_override requires a non-empty reason")

    etype = EntityType(entity_type).value
    resolved_override_id = override_id or f"ovr_{str(ULID()).lower()}"
    if isinstance(created_at, str):
        ts = datetime.fromisoformat(created_at.replace("Z", "+00:00")).replace(tzinfo=None)
    elif isinstance(created_at, datetime):
        ts = created_at.replace(tzinfo=None) if created_at.tzinfo is not None else created_at
    else:
        ts = _utcnow_naive()

    # Validate preconditions strictly BEFORE writing decision_log or manual_override.
    if action == "link":
        if target_entity_id is None:
            raise ValueError("manual_override action='link' requires target_entity_id")
        tgt_row = _load_entity_row(store, store.resolve_redirect(target_entity_id))
        if tgt_row is None:
            raise KeyError(f"Unknown target_entity_id: {target_entity_id!r}")
        if tgt_row["status"] not in ("active", "provisional"):
            raise ValueError(
                f"target_entity_id {tgt_row['entity_id']!r} has non-linkable status {tgt_row['status']!r}"
            )
        if secondary_entity_id is not None:
            sec_row = _load_entity_row(store, store.resolve_redirect(secondary_entity_id))
            if sec_row is None:
                raise KeyError(f"Unknown secondary_entity_id: {secondary_entity_id!r}")
            if sec_row["status"] not in ("active", "provisional"):
                raise ValueError(
                    f"secondary_entity_id {sec_row['entity_id']!r} has non-linkable status {sec_row['status']!r}"
                )
        elif key is None:
            raise ValueError("manual_override action='link' requires key or secondary_entity_id")
    elif action == "unlink":
        if key is None:
            raise ValueError("manual_override action='unlink' requires key")
    elif action == "promote_provisional":
        if target_entity_id is None:
            raise ValueError("manual_override action='promote_provisional' requires target_entity_id")
        tgt_row = _load_entity_row(store, store.resolve_redirect(target_entity_id))
        if tgt_row is None:
            raise KeyError(f"Unknown target_entity_id: {target_entity_id!r}")
        if tgt_row["status"] not in ("active", "provisional"):
            raise ValueError(
                f"target_entity_id {tgt_row['entity_id']!r} has non-promotable status {tgt_row['status']!r}"
            )

    details: dict[str, Any] = {
        "override_id": resolved_override_id,
        "reason": reason,
        "evidence_ref": evidence_ref,
    }
    if action == "unlink" and key is not None:
        siblings: list[str] = []
        latest = _latest_assertion_for_key(store, key)
        if latest is not None and latest["status"] == "active":
            cur_eid = store.resolve_redirect(latest["entity_id"])
            active_here = _active_keys_for_entity(store, cur_eid)
            if len(active_here) > 1:
                siblings = [x["key"].as_token() for x in active_here if x["key"] != key]
                if target_entity_id is None:
                    target_entity_id = cur_eid
        if evidence_ref and evidence_ref.startswith("pair_block:"):
            extra_tok = evidence_ref[len("pair_block:") :].strip()
            if extra_tok and extra_tok not in siblings:
                siblings.append(extra_tok)
        details["unlinked_from_keys"] = siblings
    elif action == "force_split":
        if not split_groups or len(split_groups) < 2:
            raise ValueError("manual_override action='force_split' requires >= 2 split_groups")
        details["split_groups"] = [[k.as_token() for k in grp] for grp in split_groups]
    elif action == "link" and target_entity_id and secondary_entity_id:
        tgt_keys = [x["key"].as_token() for x in _active_keys_for_entity(store, store.resolve_redirect(target_entity_id))]
        sec_keys = [x["key"].as_token() for x in _active_keys_for_entity(store, store.resolve_redirect(secondary_entity_id))]
        details["linked_key_pairs"] = [[a, b] for a in tgt_keys for b in sec_keys]

    if decision_id is None:
        dec_id = store._append_decision(
            action="override",
            entity_type=etype,
            reason_code=f"manual_{action}",
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            actor=reviewer,
            subject_entity_id=secondary_entity_id,
            target_entity_id=target_entity_id,
            key=key,
            confidence_tier="A",
            details=details,
            decided_at=ts,
        )
    else:
        dec_id = decision_id

    store.con.execute(
        """
        INSERT INTO manual_override (
            override_id, action, entity_type, source_system, source_id_type,
            source_scope, source_id, target_entity_id, secondary_entity_id,
            reason, reviewer, evidence_ref, decision_id, supersedes_override_id, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
        """,
        [
            resolved_override_id,
            action,
            etype,
            key.source_system if key else None,
            key.source_id_type if key else None,
            key.source_scope if key else None,
            key.source_id if key else None,
            target_entity_id,
            secondary_entity_id,
            reason,
            reviewer,
            evidence_ref,
            dec_id,
            ts,
        ],
    )

    unlinked_keys_parsed = [parse_source_ref_token(t) for t in (details.get("unlinked_from_keys") or [])]
    mutated, result_ids = _apply_override_effect(
        store,
        action=action,
        entity_type=etype,
        reason=reason,
        reviewer=reviewer,
        dec_id=dec_id,
        run_id=run_id,
        policy_version=policy_version,
        algorithm_version=algorithm_version,
        key=key,
        target_entity_id=target_entity_id,
        secondary_entity_id=secondary_entity_id,
        split_groups=split_groups,
        unlinked_from_keys=unlinked_keys_parsed,
    )

    if mutated:
        _emit_change_feed(
            store,
            run_id=run_id,
            event_type="override_applied",
            entity_type=etype,
            old_entity_id=secondary_entity_id or target_entity_id,
            new_entity_id=result_ids[0] if result_ids else target_entity_id,
            decision_id=dec_id,
            payload={"override_id": resolved_override_id, "action": action, "reviewer": reviewer},
            emitted_at=ts,
        )

    return ManualOverrideResult(
        override_id=resolved_override_id,
        decision_id=dec_id,
        action=action,
        mutated=mutated,
        result_entity_ids=result_ids,
    )


def enforce_manual_overrides(
    store: IdentityStore,
    run_id: str,
    *,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
) -> dict[str, int]:
    """Idempotently re-apply all persisted manual_override rows without duplicating them."""
    rows = store.con.execute(
        """
        SELECT o.override_id, o.action, o.entity_type,
               o.source_system, o.source_id_type, o.source_scope, o.source_id,
               o.target_entity_id, o.secondary_entity_id, o.reason, o.reviewer,
               o.decision_id, o.created_at, d.details_json
        FROM manual_override AS o
        LEFT JOIN decision_log AS d
            ON d.decision_id = o.decision_id
        ORDER BY o.created_at ASC, o.override_id ASC
        """
    ).fetchall()

    counts = {"checked": 0, "reapplied": 0, "skipped_missing_target": 0}
    for r in rows:
        counts["checked"] += 1
        ov_id, action, etype = str(r[0]), str(r[1]), str(r[2])
        src_sys, src_type, src_scope, src_id = r[3], r[4], r[5], r[6]
        tgt_eid = str(r[7]) if r[7] else None
        sec_eid = str(r[8]) if r[8] else None
        reason, reviewer, dec_id = str(r[9]), str(r[10]), str(r[11])
        details_raw = r[13]
        details: dict[str, Any] = {}
        if details_raw:
            try:
                details = json.loads(str(details_raw))
            except json.JSONDecodeError:
                details = {}

        key = (
            SourceRefKey(str(src_sys), str(src_type), str(src_scope), str(src_id))
            if src_sys and src_type and src_scope and src_id
            else None
        )
        split_groups: list[list[SourceRefKey]] | None = None
        if action == "force_split" and details.get("split_groups"):
            split_groups = [
                [parse_source_ref_token(tok) for tok in grp]
                for grp in details["split_groups"]
                if grp
            ]

        if action in ("link", "promote_provisional") and tgt_eid is not None:
            if _load_entity_row(store, store.resolve_redirect(tgt_eid)) is None:
                counts["skipped_missing_target"] += 1
                continue
        if action == "link" and sec_eid is not None:
            if _load_entity_row(store, store.resolve_redirect(sec_eid)) is None:
                counts["skipped_missing_target"] += 1
                continue

        unlinked_keys_parsed = [parse_source_ref_token(t) for t in (details.get("unlinked_from_keys") or [])]
        mutated, result_ids = _apply_override_effect(
            store,
            action=action,
            entity_type=etype,
            reason=reason,
            reviewer=reviewer,
            dec_id=dec_id,
            run_id=run_id,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            key=key,
            target_entity_id=tgt_eid,
            secondary_entity_id=sec_eid,
            split_groups=split_groups,
            unlinked_from_keys=unlinked_keys_parsed,
        )
        if mutated:
            _emit_change_feed(
                store,
                run_id=run_id,
                event_type="override_applied",
                entity_type=etype,
                old_entity_id=sec_eid or tgt_eid,
                new_entity_id=result_ids[0] if result_ids else tgt_eid,
                decision_id=dec_id,
                payload={"override_id": ov_id, "action": action, "reviewer": reviewer, "reapplied": True},
            )
            counts["reapplied"] += 1

    return counts


def evaluate_run_circuit_breaker(
    store: IdentityStore,
    run_id: str,
    *,
    pre_existing_active_entities: int,
    max_existing_merge_share: float = 0.005,
    cannot_link_violations: int = 0,
    dob_conflict_violations: int = 0,
    raise_on_trip: bool = True,
) -> CircuitBreakerReport:
    """Evaluate hard publication safety gates after a run before committing to Iceberg."""
    system_merges = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE (run_id = ? OR STARTS_WITH(run_id, ?)) AND action = 'merge' AND actor = 'system'",
            [run_id, f"{run_id}:"],
        ).fetchone()[0]
    )
    human_merges = int(
        store.con.execute(
            "SELECT COUNT(*) FROM decision_log WHERE (run_id = ? OR STARTS_WITH(run_id, ?)) AND action = 'merge' AND actor <> 'system'",
            [run_id, f"{run_id}:"],
        ).fetchone()[0]
    )
    merge_share = (
        (system_merges / pre_existing_active_entities)
        if pre_existing_active_entities > 0
        else 0.0
    )

    violations: list[str] = []
    if pre_existing_active_entities > 0 and merge_share > max_existing_merge_share:
        violations.append(
            f"existing_entity_merge_share {merge_share:.4%} ({system_merges}/{pre_existing_active_entities}) "
            f"> limit {max_existing_merge_share:.4%}"
        )
    if cannot_link_violations > 0:
        violations.append(f"cannot_link_violations={cannot_link_violations}")
    if dob_conflict_violations > 0:
        violations.append(f"dob_conflict_violations={dob_conflict_violations}")

    base_inv = verify_backbone_invariants(store)
    if not base_inv["all_ok"]:
        violations.append(f"backbone_invariants_failed={base_inv}")

    p4a_inv = verify_p4a_invariants(store)
    unconf_dob = int(p4a_inv["unconfirmed_dob_player_manager_links"])
    if unconf_dob > 0:
        violations.append(f"unconfirmed_dob_player_manager_links={unconf_dob}")

    # Verify manual override guards are respected by current live mappings.
    guards = get_manual_override_guards(store)
    manual_violations = 0
    if guards.blocked_key_pairs or guards.blocked_key_entities or guards.pinned_links:
        cur_rows = store.con.execute(
            """
            SELECT source_system, source_id_type, source_scope, source_id, entity_id
            FROM source_ref_current
            """
        ).fetchall()
        cur_map = {
            SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])): str(r[4])
            for r in cur_rows
        }
        for ka, kb in guards.blocked_key_pairs:
            ea = cur_map.get(ka)
            eb = cur_map.get(kb)
            if ea is not None and eb is not None and ea == eb:
                manual_violations += 1
        for k, blocked_eid in guards.blocked_key_entities:
            cur_eid = cur_map.get(k)
            if cur_eid is not None and cur_eid == store.resolve_redirect(blocked_eid):
                manual_violations += 1
        for k, expected_eid in guards.pinned_links.items():
            cur_eid = cur_map.get(k)
            if cur_eid is not None and cur_eid != store.resolve_redirect(expected_eid):
                manual_violations += 1
    if manual_violations > 0:
        violations.append(f"manual_override_guard_violations={manual_violations}")

    ok = len(violations) == 0
    report = CircuitBreakerReport(
        ok=ok,
        run_id=run_id,
        pre_existing_active_entities=pre_existing_active_entities,
        system_merges_in_run=system_merges,
        human_merges_in_run=human_merges,
        existing_merge_share=merge_share,
        max_existing_merge_share=max_existing_merge_share,
        cannot_link_violations=cannot_link_violations,
        dob_conflict_violations=dob_conflict_violations,
        manual_guard_violations=manual_violations,
        backbone_invariants_ok=bool(base_inv["all_ok"]),
        p4a_unconfirmed_dob_links=unconf_dob,
        violations=tuple(violations),
    )
    if not ok and raise_on_trip:
        raise CircuitBreakerTripped(
            "Circuit breaker tripped; publication aborted: " + "; ".join(violations)
        )
    return report


_FEMALE_RETIRE_REASON = "retired_out_of_scope_gender_female"


def has_active_female_scope(store: IdentityStore) -> bool:
    """Return True when any active/provisional female entity, women match, or open women review remains."""
    ent_cnt = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM entity
            WHERE status IN ('active', 'provisional')
              AND LOWER(COALESCE(gender, '')) = 'female'
            """
        ).fetchone()[0]
    )
    if ent_cnt > 0:
        return True
    team_cnt = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM club_team ct
            JOIN entity e ON e.entity_id = ct.team_entity_id
            WHERE e.status IN ('active', 'provisional')
              AND (
                  LOWER(COALESCE(ct.gender, '')) = 'female'
                  OR LOWER(COALESCE(ct.team_kind, '')) = 'women'
              )
            """
        ).fetchone()[0]
    )
    if team_cnt > 0:
        return True
    match_cnt = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM canonical_match cm
            JOIN entity e ON e.entity_id = cm.match_entity_id
            WHERE e.status IN ('active', 'provisional')
              AND LOWER(COALESCE(cm.stratum, '')) = 'women'
            """
        ).fetchone()[0]
    )
    if match_cnt > 0:
        return True
    rev_cnt = int(
        store.con.execute(
            """
            SELECT COUNT(*) FROM review_item
            WHERE status = 'open'
              AND LOWER(COALESCE(stratum, '')) = 'women'
            """
        ).fetchone()[0]
    )
    return rev_cnt > 0


def retire_female_scope(
    store: IdentityStore,
    run_id: str,
    *,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
) -> dict[str, int]:
    """Idempotently retire out-of-scope female entities, assertions, and open women review items.

    Preserves shared parent clubs (e.g. clubs with both men's and women's teams),
    shared venues/referees/managers/players that still have non-female active assertions,
    and keeps append-only decision_log / source_ref_assertion / change_feed history intact.
    """
    con = store.con

    # 1. Female competitions
    female_comp_eids = {
        str(r[0])
        for r in con.execute(
            "SELECT entity_id FROM entity WHERE entity_type = 'competition' AND LOWER(COALESCE(gender, '')) = 'female'"
        ).fetchall()
    }

    # 2. Female season phases & exclusively female seasons
    female_phase_eids: set[str] = set()
    female_season_eids: set[str] = set()
    if female_comp_eids:
        all_phases = con.execute(
            "SELECT phase_entity_id, season_entity_id, competition_entity_id FROM season_phase"
        ).fetchall()
        non_female_seasons: set[str] = set()
        candidate_female_seasons: set[str] = set()
        for phs_id, sea_id, cmp_id in all_phases:
            if str(cmp_id) in female_comp_eids:
                female_phase_eids.add(str(phs_id))
                candidate_female_seasons.add(str(sea_id))
            else:
                non_female_seasons.add(str(sea_id))
        female_season_eids = candidate_female_seasons - non_female_seasons

    # 3. Female matches (from female competitions, stratum='women', or gender='female')
    female_match_eids = {
        str(r[0])
        for r in con.execute(
            "SELECT entity_id FROM entity WHERE entity_type = 'match' AND LOWER(COALESCE(gender, '')) = 'female'"
        ).fetchall()
    }
    for meid, ceid, stratum in con.execute(
        "SELECT match_entity_id, competition_entity_id, stratum FROM canonical_match"
    ).fetchall():
        if (ceid is not None and str(ceid) in female_comp_eids) or str(stratum or "").lower() == "women":
            female_match_eids.add(str(meid))

    retired_source_matches: set[tuple[str, str]] = set()
    if female_match_eids:
        for ss, sid, eid in con.execute(
            "SELECT source_system, source_id, entity_id FROM source_ref_assertion WHERE entity_type = 'match'"
        ).fetchall():
            if store.resolve_redirect(str(eid)) in female_match_eids:
                retired_source_matches.add((str(ss).lower(), str(sid)))

    # 4. Female teams
    female_team_eids = {
        str(r[0])
        for r in con.execute(
            "SELECT entity_id FROM entity WHERE entity_type = 'team' AND LOWER(COALESCE(gender, '')) = 'female'"
        ).fetchall()
    }
    club_teams_rows = con.execute(
        "SELECT team_entity_id, club_entity_id, gender, team_kind FROM club_team"
    ).fetchall()
    for tid, _cid, gender, tkind in club_teams_rows:
        if str(gender or "").lower() == "female" or str(tkind or "").lower() == "women":
            female_team_eids.add(str(tid))

    # 5. Exclusively female clubs (NEVER retire shared clubs like Arsenal/Chelsea/Barcelona)
    female_teams_by_club: dict[str, int] = {}
    non_female_teams_by_club: dict[str, int] = {}
    for tid, cid, _gender, _tkind in club_teams_rows:
        if cid is None:
            continue
        cid_s = str(cid)
        if str(tid) in female_team_eids:
            female_teams_by_club[cid_s] = female_teams_by_club.get(cid_s, 0) + 1
        else:
            non_female_teams_by_club[cid_s] = non_female_teams_by_club.get(cid_s, 0) + 1
    female_only_club_eids = {
        cid
        for cid, fcnt in female_teams_by_club.items()
        if fcnt > 0 and non_female_teams_by_club.get(cid, 0) == 0
    }
    # Preserve any parent club whose active parent_club source ref matches an active non-female team
    # (e.g. a men's club whose legacy club_team row still pointed to a retired women-tagged team).
    if female_only_club_eids:
        active_non_female_team_refs = {
            (str(r[0]).lower(), str(r[1]))
            for r in con.execute(
                """
                SELECT r.source_system, r.source_id, r.entity_id
                FROM source_ref_current r
                JOIN entity e ON e.entity_id = r.entity_id
                WHERE r.entity_type = 'team'
                  AND e.status IN ('active', 'provisional')
                """
            ).fetchall()
            if str(r[2]) not in female_team_eids
        }
        protected_club_eids = {
            str(r[0])
            for r in con.execute(
                """
                SELECT entity_id, source_system, source_id
                FROM source_ref_current
                WHERE entity_type = 'club' AND source_scope = 'parent_club'
                """
            ).fetchall()
            if str(r[0]) in female_only_club_eids
            and (str(r[1]).lower(), str(r[2])) in active_non_female_team_refs
        }
        female_only_club_eids -= protected_club_eids

    # 6. Explicitly female persons/venues
    female_other_eids = {
        str(r[0])
        for r in con.execute(
            """
            SELECT entity_id FROM entity
            WHERE entity_type IN ('player', 'manager', 'referee', 'venue')
              AND LOWER(COALESCE(gender, '')) = 'female'
            """
        ).fetchall()
    }

    retired_eids: set[str] = (
        female_comp_eids
        | female_phase_eids
        | female_season_eids
        | female_match_eids
        | female_team_eids
        | female_only_club_eids
        | female_other_eids
    )

    def _is_retired_match_scoped(source_system: str, source_scope: str) -> bool:
        if not retired_source_matches or not source_scope.startswith("match:"):
            return False
        rest = source_scope[6:]
        mid = rest.split(":", 1)[0]
        return (source_system.lower(), mid) in retired_source_matches

    # 8. Retract active assertions on retired entities or match-scoped to retired female matches
    latest_active = con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id,
               assertion_id, entity_id, entity_type, confidence_tier
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY source_system, source_id_type, source_scope, source_id
                       ORDER BY asserted_at DESC, assertion_id DESC
                   ) AS rn
            FROM source_ref_assertion
        )
        WHERE rn = 1 AND status = 'active'
        ORDER BY source_system, source_id_type, source_scope, source_id
        """
    ).fetchall()

    retracted_count = 0
    retracted_candidate_eids: set[str] = set()
    for r in latest_active:
        src_sys, src_type, src_scope, src_id = str(r[0]), str(r[1]), str(r[2]), str(r[3])
        prev_ast_id, raw_eid, etype, prev_tier = str(r[4]), str(r[5]), str(r[6]), str(r[7])
        resolved_eid = store.resolve_redirect(raw_eid)
        if resolved_eid not in retired_eids and not _is_retired_match_scoped(src_sys, src_scope):
            continue
        key = SourceRefKey(src_sys, src_type, src_scope, src_id)
        ts = _next_monotonic_ts(
            store,
            "source_ref_assertion",
            "asserted_at",
            "source_system = ? AND source_id_type = ? AND source_scope = ? AND source_id = ?",
            [src_sys, src_type, src_scope, src_id],
        )
        dec_id = store._append_decision(
            action="retract_xref",
            entity_type=etype,
            subject_entity_id=resolved_eid,
            key=key,
            confidence_tier=prev_tier,
            reason_code=_FEMALE_RETIRE_REASON,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            decided_at=ts,
        )
        store._append_assertion(
            key=key,
            entity_id=resolved_eid,
            entity_type=etype,
            status="retracted",
            confidence_tier=prev_tier,
            link_method=_FEMALE_RETIRE_REASON,
            calibrated_probability=None,
            decision_id=dec_id,
            supersedes_assertion_id=prev_ast_id,
            run_id=run_id,
            asserted_at=ts,
        )
        retracted_count += 1
        if etype in ("player", "manager", "referee", "venue"):
            retracted_candidate_eids.add(resolved_eid)

    # Include historically retracted female-match-only persons/venues so reruns stay clean
    for ss, sc, raw_eid, etype in con.execute(
        """
        SELECT source_system, source_scope, entity_id, entity_type
        FROM source_ref_assertion
        WHERE entity_type IN ('player', 'manager', 'referee', 'venue')
          AND (
              (status = 'retracted' AND link_method = ?)
              OR source_scope LIKE 'match:%'
          )
        """,
        [_FEMALE_RETIRE_REASON],
    ).fetchall():
        if _is_retired_match_scoped(str(ss), str(sc)):
            retracted_candidate_eids.add(store.resolve_redirect(str(raw_eid)))

    # 9. Add orphan persons/venues that only existed due to retracted female assertions
    if retracted_candidate_eids:
        still_active_eids = {
            str(r[0])
            for r in con.execute(
                "SELECT DISTINCT entity_id FROM source_ref_current WHERE entity_type IN ('player', 'manager', 'referee', 'venue')"
            ).fetchall()
        }
        for cand_eid in retracted_candidate_eids:
            if cand_eid not in still_active_eids:
                retired_eids.add(cand_eid)

    # 10. Retire active/provisional entities in deterministic sorted order
    retired_entities_count = 0
    if retired_eids:
        live_rows = con.execute(
            """
            SELECT entity_id, entity_type, status
            FROM entity
            WHERE status IN ('active', 'provisional')
            ORDER BY entity_id
            """
        ).fetchall()
        for eid_raw, etype_raw, old_status_raw in live_rows:
            eid = str(eid_raw)
            if eid not in retired_eids:
                continue
            etype = str(etype_raw)
            old_status = str(old_status_raw)
            ts = _next_monotonic_ts(store, "entity", "updated_at", "entity_id = ?", [eid])
            dec_id = store._append_decision(
                action="retire_entity",
                entity_type=etype,
                subject_entity_id=eid,
                reason_code=_FEMALE_RETIRE_REASON,
                policy_version=policy_version,
                algorithm_version=algorithm_version,
                run_id=run_id,
                details={"previous_status": old_status},
                decided_at=ts,
            )
            con.execute(
                "UPDATE entity SET status = 'retired', updated_at = ? WHERE entity_id = ?",
                [ts, eid],
            )
            _emit_change_feed(
                store,
                run_id=run_id,
                event_type="status_change",
                entity_type=etype,
                old_entity_id=eid,
                new_entity_id=eid,
                decision_id=dec_id,
                payload={
                    "old_status": old_status,
                    "new_status": "retired",
                    "reason": _FEMALE_RETIRE_REASON,
                },
                emitted_at=ts,
            )
            retired_entities_count += 1

    # 11. Dismiss open review items referencing women stratum, retired entities, or retracted female refs
    retracted_female_tokens: set[str] = {
        SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])).as_token()
        for r in con.execute(
            """
            SELECT DISTINCT source_system, source_id_type, source_scope, source_id
            FROM source_ref_assertion
            WHERE status = 'retracted' AND link_method = ?
            """,
            [_FEMALE_RETIRE_REASON],
        ).fetchall()
    }
    open_reviews = con.execute(
        """
        SELECT review_item_id, entity_type, stratum, left_ref, right_ref
        FROM review_item
        WHERE status = 'open'
        ORDER BY review_item_id
        """
    ).fetchall()
    dismissed_reviews_count = 0
    for rev_id, etype, stratum, left_ref, right_ref in open_reviews:
        l_tok = str(left_ref) if left_ref is not None else ""
        r_tok = str(right_ref) if right_ref is not None else ""
        if not (
            str(stratum or "").lower() == "women"
            or l_tok in retired_eids
            or r_tok in retired_eids
            or l_tok in retracted_female_tokens
            or r_tok in retracted_female_tokens
        ):
            continue
        ts = _next_monotonic_ts(store, "review_item", "resolved_at", "review_item_id = ?", [str(rev_id)])
        dec_id = store._append_decision(
            action="reject",
            entity_type=str(etype),
            reason_code=_FEMALE_RETIRE_REASON,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            details={"review_item_id": str(rev_id), "left_ref": l_tok or None, "right_ref": r_tok or None},
            decided_at=ts,
        )
        con.execute(
            """
            UPDATE review_item
            SET status = 'dismissed',
                reviewer = 'system',
                resolution_note = ?,
                resolution_decision_id = ?,
                resolved_at = ?
            WHERE review_item_id = ? AND status = 'open'
            """,
            [_FEMALE_RETIRE_REASON, dec_id, ts, str(rev_id)],
        )
        dismissed_reviews_count += 1

    return {
        "entities_retired": retired_entities_count,
        "assertions_retracted": retracted_count,
        "review_items_dismissed": dismissed_reviews_count,
    }


def dismiss_superseded_open_reviews(
    store: IdentityStore,
    run_id: str,
    *,
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p4b-0.3.0",
) -> dict[str, int]:
    """Idempotently dismiss open review_items whose left_ref and right_ref share one live entity_id.

    Never touches non-open review_item rows (resolved_link / resolved_unlink / dismissed).
    """
    con = store.con
    cur_rows = con.execute(
        """
        SELECT source_system, source_id_type, source_scope, source_id, entity_id
        FROM source_ref_current
        """
    ).fetchall()
    cur_eid_by_tok: dict[str, str] = {
        SourceRefKey(str(r[0]), str(r[1]), str(r[2]), str(r[3])).as_token(): str(r[4])
        for r in cur_rows
    }
    open_rows = con.execute(
        """
        SELECT review_item_id, entity_type, left_ref, right_ref
        FROM review_item
        WHERE status = 'open'
          AND left_ref IS NOT NULL
          AND right_ref IS NOT NULL
          AND COALESCE(reason_code, '') NOT IN ('persisted_dob_drift', 'persisted_cannot_link_drift')
        ORDER BY review_item_id
        """
    ).fetchall()

    dismissed = 0
    reason_note = "superseded_same_live_entity"
    for rev_id, etype, left_ref, right_ref in open_rows:
        l_tok = str(left_ref)
        r_tok = str(right_ref)
        l_eid = cur_eid_by_tok.get(l_tok)
        r_eid = cur_eid_by_tok.get(r_tok)
        if not l_eid or not r_eid or l_eid != r_eid:
            continue
        ts = _next_monotonic_ts(store, "review_item", "resolved_at", "review_item_id = ?", [str(rev_id)])
        dec_id = store._append_decision(
            action="reject",
            entity_type=str(etype),
            reason_code=reason_note,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            subject_entity_id=l_eid,
            target_entity_id=l_eid,
            details={"review_item_id": str(rev_id), "left_ref": l_tok, "right_ref": r_tok},
            decided_at=ts,
        )
        con.execute(
            """
            UPDATE review_item
            SET status = 'dismissed',
                reviewer = 'system',
                resolution_note = ?,
                resolution_decision_id = ?,
                resolved_at = ?
            WHERE review_item_id = ? AND status = 'open'
            """,
            [reason_note, dec_id, ts, str(rev_id)],
        )
        dismissed += 1

    return {"superseded_reviews_dismissed": dismissed}
