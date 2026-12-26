"""Walking skeleton persistent DuckDB store for iceberg.identity.* (P0 #2884).

Implements:
- Deterministic sorted reconciliation of external source refs (0-diff replay against state)
- Append-only source_ref_assertion, decision_log, manual_override, change_feed
- Disappeared source_id -> status='stale' (never deletes entity)
- Hard vetoes (cannot-link, gender/age, confirmed DOB exempting FBref birth_year,
  ClubElo ~CC:Name quarantine, within-source duplicate veto)
- Redirect chain collapsing & zero ID reuse
- Circuit breaker on abnormal merge share
- Append-only JSONL backup & restore of human decisions (manual_override + review_item)
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

import duckdb
from ulid import ULID

from identity.ids import EntityType, SourceRefKey, allocate_entity_id, validate_entity_id
from identity.schemas import apply_ddl
from scrapers.base.atomic_state import atomic_write_text
from scrapers.base.safe_raw import safe_join_under


class VetoViolationError(ValueError):
    """Raised when a proposed merge violates a hard identity veto."""

    def __init__(self, veto_code: str, message: str) -> None:
        super().__init__(f"[{veto_code}] {message}")
        self.veto_code = veto_code


class CircuitBreakerTripped(RuntimeError):
    """Raised when a run proposes merging more than the allowed share of active entities."""


@dataclass(frozen=True)
class SourceRefRecord:
    """Incoming source reference observation for reconciliation."""

    key: SourceRefKey
    entity_type: EntityType | str
    canonical_name: str | None = None
    gender: str | None = None
    age_group: str | None = None
    country_code: str | None = None
    is_provisional: bool = False
    confidence_tier: str = "A"
    link_method: str = "source_anchor"
    calibrated_probability: float | None = 1.0


@dataclass(frozen=True)
class MergeCandidateMeta:
    """Optional attributes checked against hard vetoes before merging two entities."""

    cannot_link: bool = False
    left_gender: str | None = None
    right_gender: str | None = None
    left_age_group: str | None = None
    right_age_group: str | None = None
    left_dob: date | str | None = None
    right_dob: date | str | None = None
    left_dob_source_field: str | None = None
    right_dob_source_field: str | None = None
    left_clubelo_key: str | None = None
    right_clubelo_key: str | None = None
    match_signatures_count: int = 0
    same_source_duplicate_override: bool = False


@dataclass(frozen=True)
class ReconcileResult:
    created: int
    reactivated: int
    staled: int
    unchanged: int

    @property
    def total_changes(self) -> int:
        return self.created + self.reactivated + self.staled


def _utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _is_placeholder_jan1(dob_str: str) -> bool:
    return dob_str.endswith("-01-01")


def _normalize_dob(val: date | str | None) -> str | None:
    if val is None:
        return None
    if isinstance(val, date):
        return val.isoformat()
    s = str(val).strip()
    if not s or len(s) < 10:
        return None
    return s[:10]


def check_hard_vetoes(
    meta: MergeCandidateMeta,
    *,
    clubelo_min_match_signatures: int = 3,
    ignore_placeholder_jan1: bool = True,
) -> None:
    """Validate all P0 hard vetoes; raises VetoViolationError on conflict."""
    if meta.cannot_link:
        raise VetoViolationError(
            "cannot_link_same_match",
            "Two distinct players appearing in the same match cannot be merged.",
        )

    lg = (meta.left_gender or "").strip().lower()
    rg = (meta.right_gender or "").strip().lower()
    if lg in ("male", "female") and rg in ("male", "female") and lg != rg:
        raise VetoViolationError(
            "gender_age_group_isolation",
            f"Cannot merge across gender boundary ({lg} vs {rg}).",
        )

    la = (meta.left_age_group or "").strip().lower()
    ra = (meta.right_age_group or "").strip().lower()
    if la and ra and la != "unknown" and ra != "unknown" and la != ra:
        raise VetoViolationError(
            "gender_age_group_isolation",
            f"Cannot merge across age group boundary ({la} vs {ra}).",
        )

    # ClubElo provisional ~CC:Name quarantine
    for key in (meta.left_clubelo_key, meta.right_clubelo_key):
        if key and str(key).startswith("~"):
            if meta.match_signatures_count < clubelo_min_match_signatures:
                raise VetoViolationError(
                    "clubelo_provisional_quarantine",
                    f"Provisional ClubElo club {key!r} has {meta.match_signatures_count} "
                    f"< {clubelo_min_match_signatures} match signatures.",
                )

    # Confirmed DOB conflict (explicitly exempts fbref.birth_year as soft signal only)
    l_field = (meta.left_dob_source_field or "").strip().lower()
    r_field = (meta.right_dob_source_field or "").strip().lower()
    if l_field != "fbref.birth_year" and r_field != "fbref.birth_year":
        l_dob = _normalize_dob(meta.left_dob)
        r_dob = _normalize_dob(meta.right_dob)
        if l_dob and r_dob and l_dob != r_dob:
            if not (ignore_placeholder_jan1 and (_is_placeholder_jan1(l_dob) or _is_placeholder_jan1(r_dob))):
                raise VetoViolationError(
                    "confirmed_dob_conflict",
                    f"Confirmed DOB conflict: {l_dob} vs {r_dob}.",
                )


class IdentityStore:
    """Context-managed DuckDB store implementing the P0 walking skeleton."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        memory_limit: str = "4GB",
        threads: int = 4,
        spill_dir: Path | None = None,
        circuit_breaker_max_merge_share: float = 0.005,
        clubelo_min_match_signatures: int = 3,
    ) -> None:
        self.db_path = str(db_path)
        self.memory_limit = memory_limit
        self.threads = threads
        self.spill_dir = Path(spill_dir) if spill_dir is not None else None
        self.circuit_breaker_max_merge_share = circuit_breaker_max_merge_share
        self.clubelo_min_match_signatures = clubelo_min_match_signatures
        self.con = duckdb.connect(self.db_path)
        self._configure_resources()
        apply_ddl(self.con)

    def _configure_resources(self) -> None:
        self.con.execute(f"SET memory_limit = '{self.memory_limit}'")
        self.con.execute(f"SET threads = {int(self.threads)}")
        self.con.execute("SET preserve_insertion_order = false")
        if self.spill_dir is not None:
            self.spill_dir.mkdir(parents=True, exist_ok=True)
            safe_dir = str(self.spill_dir).replace("'", "''")
            self.con.execute(f"SET temp_directory = '{safe_dir}'")

    def close(self) -> None:
        self.con.close()

    def __enter__(self) -> "IdentityStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def resolve_redirect(self, entity_id: str) -> str:
        """Return current live entity_id following redirect chain (collapsed)."""
        row = self.con.execute(
            "SELECT current_entity_id FROM redirect WHERE old_entity_id = ?",
            [entity_id],
        ).fetchone()
        return str(row[0]) if row else entity_id

    def _latest_assertions(self) -> dict[SourceRefKey, dict[str, Any]]:
        rows = self.con.execute(
            """
            SELECT source_system, source_id_type, source_scope, source_id,
                   assertion_id, entity_id, entity_type, status
            FROM (
                SELECT *,
                       ROW_NUMBER() OVER (
                           PARTITION BY source_system, source_id_type, source_scope, source_id
                           ORDER BY asserted_at DESC, assertion_id DESC
                       ) AS rn
                FROM source_ref_assertion
            )
            WHERE rn = 1
            """
        ).fetchall()
        result: dict[SourceRefKey, dict[str, Any]] = {}
        for r in rows:
            k = SourceRefKey(r[0], r[1], r[2], r[3])
            result[k] = {
                "assertion_id": r[4],
                "entity_id": r[5],
                "entity_type": r[6],
                "status": r[7],
            }
        return result

    def _append_decision(
        self,
        *,
        action: str,
        entity_type: str,
        reason_code: str,
        policy_version: str,
        algorithm_version: str,
        run_id: str,
        actor: str = "system",
        subject_entity_id: str | None = None,
        target_entity_id: str | None = None,
        key: SourceRefKey | None = None,
        confidence_tier: str | None = None,
        details: dict[str, Any] | None = None,
        decided_at: datetime | None = None,
    ) -> str:
        decision_id = f"dec_{str(ULID()).lower()}"
        ts = decided_at or _utcnow_naive()
        self.con.execute(
            """
            INSERT INTO decision_log (
                decision_id, action, entity_type, subject_entity_id, target_entity_id,
                source_system, source_id_type, source_scope, source_id,
                confidence_tier, reason_code, details_json,
                policy_version, algorithm_version, run_id, actor, decided_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                decision_id,
                action,
                entity_type,
                subject_entity_id,
                target_entity_id,
                key.source_system if key else None,
                key.source_id_type if key else None,
                key.source_scope if key else None,
                key.source_id if key else None,
                confidence_tier,
                reason_code,
                json.dumps(details, sort_keys=True) if details is not None else None,
                policy_version,
                algorithm_version,
                run_id,
                actor,
                ts,
            ],
        )
        return decision_id

    def _append_assertion(
        self,
        *,
        key: SourceRefKey,
        entity_id: str,
        entity_type: str,
        status: str,
        confidence_tier: str,
        link_method: str,
        calibrated_probability: float | None,
        decision_id: str,
        supersedes_assertion_id: str | None,
        run_id: str,
        asserted_at: datetime | None = None,
    ) -> str:
        assertion_id = f"ast_{str(ULID()).lower()}"
        ts = asserted_at or _utcnow_naive()
        self.con.execute(
            """
            INSERT INTO source_ref_assertion (
                assertion_id, source_system, source_id_type, source_scope, source_id,
                entity_id, entity_type, status, confidence_tier, link_method,
                calibrated_probability, decision_id, supersedes_assertion_id,
                asserted_at, run_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                assertion_id,
                key.source_system,
                key.source_id_type,
                key.source_scope,
                key.source_id,
                entity_id,
                entity_type,
                status,
                confidence_tier,
                link_method,
                calibrated_probability,
                decision_id,
                supersedes_assertion_id,
                ts,
                run_id,
            ],
        )
        return assertion_id

    def reconcile_source_refs(
        self,
        run_id: str,
        records: Iterable[SourceRefRecord],
        *,
        covered_namespaces: set[tuple[str, str, str]] | None = None,
        policy_version: str = "2026-12-26.1",
        algorithm_version: str = "identity-p0-skeleton-0.1.0",
    ) -> ReconcileResult:
        """Deterministically reconcile source refs against persisted state.

        Rerunning on identical input produces 0 created, 0 reactivated, 0 staled, 0 writes.
        """
        # Deduplicate deterministically by SourceRefKey sort order.
        dedup: dict[SourceRefKey, SourceRefRecord] = {}
        for rec in sorted(records, key=lambda r: r.key):
            dedup[rec.key] = rec

        existing = self._latest_assertions()
        created = 0
        reactivated = 0
        staled = 0
        unchanged = 0
        now = _utcnow_naive()

        for key in sorted(dedup):
            rec = dedup[key]
            etype = EntityType(rec.entity_type).value
            prev = existing.get(key)
            if prev is not None:
                if prev["status"] == "active":
                    unchanged += 1
                    continue
                if prev["status"] == "stale":
                    target_eid = self.resolve_redirect(prev["entity_id"])
                    dec_id = self._append_decision(
                        action="reactivate_xref",
                        entity_type=etype,
                        reason_code="source_id_reappeared",
                        policy_version=policy_version,
                        algorithm_version=algorithm_version,
                        run_id=run_id,
                        target_entity_id=target_eid,
                        key=key,
                        confidence_tier=rec.confidence_tier,
                        decided_at=now,
                    )
                    self._append_assertion(
                        key=key,
                        entity_id=target_eid,
                        entity_type=etype,
                        status="active",
                        confidence_tier=rec.confidence_tier,
                        link_method=rec.link_method,
                        calibrated_probability=rec.calibrated_probability,
                        decision_id=dec_id,
                        supersedes_assertion_id=prev["assertion_id"],
                        run_id=run_id,
                        asserted_at=now,
                    )
                    reactivated += 1
                    continue
                unchanged += 1
                continue

            eid = allocate_entity_id(etype)
            status = "provisional" if rec.is_provisional else "active"
            self.con.execute(
                """
                INSERT INTO entity (
                    entity_id, entity_type, status, merged_into_id, canonical_name,
                    gender, age_group, country_code, is_provisional,
                    created_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    eid,
                    etype,
                    status,
                    rec.canonical_name,
                    rec.gender,
                    rec.age_group,
                    rec.country_code,
                    rec.is_provisional,
                    run_id,
                    now,
                    now,
                ],
            )
            dec_id = self._append_decision(
                action="create_entity",
                entity_type=etype,
                reason_code="new_source_ref",
                policy_version=policy_version,
                algorithm_version=algorithm_version,
                run_id=run_id,
                subject_entity_id=eid,
                target_entity_id=eid,
                key=key,
                confidence_tier=rec.confidence_tier,
                decided_at=now,
            )
            self._append_assertion(
                key=key,
                entity_id=eid,
                entity_type=etype,
                status="active",
                confidence_tier=rec.confidence_tier,
                link_method=rec.link_method,
                calibrated_probability=rec.calibrated_probability,
                decision_id=dec_id,
                supersedes_assertion_id=None,
                run_id=run_id,
                asserted_at=now,
            )
            created += 1

        # Missing source_ids in covered namespaces -> mark stale (NEVER delete entity).
        if covered_namespaces:
            for key in sorted(existing):
                ns = (key.source_system, key.source_id_type, key.source_scope)
                if ns not in covered_namespaces:
                    continue
                if key in dedup:
                    continue
                prev = existing[key]
                if prev["status"] != "active":
                    continue
                target_eid = self.resolve_redirect(prev["entity_id"])
                dec_id = self._append_decision(
                    action="mark_stale",
                    entity_type=prev["entity_type"],
                    reason_code="source_id_missing_in_snapshot",
                    policy_version=policy_version,
                    algorithm_version=algorithm_version,
                    run_id=run_id,
                    subject_entity_id=target_eid,
                    key=key,
                    decided_at=now,
                )
                self._append_assertion(
                    key=key,
                    entity_id=target_eid,
                    entity_type=prev["entity_type"],
                    status="stale",
                    confidence_tier="D",
                    link_method="missing_in_snapshot",
                    calibrated_probability=None,
                    decision_id=dec_id,
                    supersedes_assertion_id=prev["assertion_id"],
                    run_id=run_id,
                    asserted_at=now,
                )
                staled += 1

        return ReconcileResult(
            created=created,
            reactivated=reactivated,
            staled=staled,
            unchanged=unchanged,
        )

    def _active_namespaces_for_entity(self, entity_id: str) -> set[tuple[str, str, str]]:
        rows = self.con.execute(
            """
            SELECT DISTINCT source_system, source_id_type, source_scope
            FROM source_ref_current
            WHERE entity_id = ?
            """,
            [entity_id],
        ).fetchall()
        return {(r[0], r[1], r[2]) for r in rows}

    def merge_entities(
        self,
        run_id: str,
        source_entity_id: str,
        target_entity_id: str,
        *,
        reason: str = "verified_match",
        meta: MergeCandidateMeta | None = None,
        policy_version: str = "2026-12-26.1",
        algorithm_version: str = "identity-p0-skeleton-0.1.0",
        actor: str = "system",
        bypass_circuit_breaker: bool = False,
        proposed_merges_in_run: int = 1,
    ) -> str:
        """Merge source_entity_id into target_entity_id with redirect chain collapsing."""
        src_type = validate_entity_id(source_entity_id)
        tgt_type = validate_entity_id(target_entity_id)
        if src_type != tgt_type:
            raise VetoViolationError(
                "entity_type_mismatch",
                f"Cannot merge {src_type.value} into {tgt_type.value}.",
            )
        src_live = self.resolve_redirect(source_entity_id)
        tgt_live = self.resolve_redirect(target_entity_id)
        if src_live == tgt_live:
            raise ValueError(f"Entities already resolve to same ID {tgt_live!r}")

        # Verify both live entities exist and are active/provisional before merging.
        for label, eid in (("source", src_live), ("target", tgt_live)):
            row = self.con.execute(
                "SELECT status FROM entity WHERE entity_id = ?",
                [eid],
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown {label} entity_id: {eid!r}")
            if row[0] not in ("active", "provisional"):
                raise ValueError(f"{label} entity_id {eid!r} has non-mergeable status {row[0]!r}")

        # Check within-source duplicate policy
        cand_meta = meta or MergeCandidateMeta()
        src_ns = self._active_namespaces_for_entity(src_live)
        tgt_ns = self._active_namespaces_for_entity(tgt_live)
        overlap = src_ns & tgt_ns
        if overlap and not cand_meta.same_source_duplicate_override:
            raise VetoViolationError(
                "same_source_duplicate_id",
                f"Merging {src_live} and {tgt_live} would place two IDs from "
                f"{sorted(overlap)} on one entity without manual override.",
            )

        check_hard_vetoes(
            cand_meta,
            clubelo_min_match_signatures=self.clubelo_min_match_signatures,
        )

        # Circuit breaker check (count prior merges already recorded for this run_id too)
        if not bypass_circuit_breaker:
            active_count = self.con.execute(
                "SELECT COUNT(*) FROM entity WHERE status IN ('active', 'provisional')"
            ).fetchone()[0]
            prior_merges = self.con.execute(
                "SELECT COUNT(*) FROM decision_log WHERE run_id = ? AND action = 'merge'",
                [run_id],
            ).fetchone()[0]
            effective_merges = max(int(proposed_merges_in_run), int(prior_merges) + 1)
            if active_count > 0:
                share = effective_merges / active_count
                if share > self.circuit_breaker_max_merge_share:
                    raise CircuitBreakerTripped(
                        f"Circuit breaker tripped: {effective_merges}/{active_count} "
                        f"({share:.2%}) > {self.circuit_breaker_max_merge_share:.2%}"
                    )

        now = _utcnow_naive()
        dec_id = self._append_decision(
            action="merge",
            entity_type=src_type.value,
            reason_code=reason,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            actor=actor,
            subject_entity_id=src_live,
            target_entity_id=tgt_live,
            decided_at=now,
        )

        # Mark old entity merged (never deleted, never reused)
        self.con.execute(
            """
            UPDATE entity
            SET status = 'merged', merged_into_id = ?, updated_at = ?
            WHERE entity_id = ?
            """,
            [tgt_live, now, src_live],
        )

        # Insert redirect and collapse any existing chain X -> src_live to X -> tgt_live
        self.con.execute(
            """
            INSERT INTO redirect (
                old_entity_id, current_entity_id, entity_type, reason, decision_id, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [src_live, tgt_live, src_type.value, reason, dec_id, now, now],
        )
        self.con.execute(
            """
            UPDATE redirect
            SET current_entity_id = ?, updated_at = ?
            WHERE current_entity_id = ? AND old_entity_id <> ?
            """,
            [tgt_live, now, src_live, tgt_live],
        )

        self.con.execute(
            """
            INSERT INTO change_feed (
                event_id, run_id, event_type, entity_type, old_entity_id, new_entity_id,
                decision_id, payload_json, emitted_at
            ) VALUES (?, ?, 'merge', ?, ?, ?, ?, ?, ?)
            """,
            [
                f"chg_{str(ULID()).lower()}",
                run_id,
                src_type.value,
                src_live,
                tgt_live,
                dec_id,
                json.dumps({"reason": reason}, sort_keys=True),
                now,
            ],
        )
        return dec_id

    def record_manual_override(
        self,
        *,
        action: str,
        entity_type: EntityType | str,
        reason: str,
        reviewer: str,
        key: SourceRefKey | None = None,
        target_entity_id: str | None = None,
        secondary_entity_id: str | None = None,
        evidence_ref: str | None = None,
        run_id: str = "manual",
        policy_version: str = "2026-12-26.1",
        algorithm_version: str = "identity-p0-skeleton-0.1.0",
        override_id: str | None = None,
        decision_id: str | None = None,
        supersedes_override_id: str | None = None,
        created_at: datetime | str | None = None,
    ) -> str:
        """Append an immutable manual_override decision (never overwritten by rebuilds)."""
        etype = EntityType(entity_type).value
        if isinstance(created_at, str):
            now = datetime.fromisoformat(created_at)
        elif isinstance(created_at, datetime):
            now = created_at
        else:
            now = _utcnow_naive()
        resolved_override_id = override_id or f"ovr_{str(ULID()).lower()}"
        if decision_id is None:
            dec_id = self._append_decision(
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
                details={
                    "override_id": resolved_override_id,
                    "reason": reason,
                    "evidence_ref": evidence_ref,
                },
                decided_at=now,
            )
        else:
            dec_id = decision_id
        self.con.execute(
            """
            INSERT INTO manual_override (
                override_id, action, entity_type, source_system, source_id_type,
                source_scope, source_id, target_entity_id, secondary_entity_id,
                reason, reviewer, evidence_ref, decision_id, supersedes_override_id, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                supersedes_override_id,
                now,
            ],
        )
        return resolved_override_id

    def add_review_item(
        self,
        *,
        queue: str,
        entity_type: EntityType | str,
        reason_code: str,
        run_id: str,
        stratum: str | None = None,
        priority: int = 50,
        left_ref: str | None = None,
        right_ref: str | None = None,
        candidate_pair_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> str:
        review_item_id = f"rev_{str(ULID()).lower()}"
        now = _utcnow_naive()
        self.con.execute(
            """
            INSERT INTO review_item (
                review_item_id, queue, entity_type, stratum, reason_code,
                priority, status, left_ref, right_ref, candidate_pair_id,
                details_json, resolution_decision_id, reviewer, resolution_note,
                created_at, resolved_at, run_id
            ) VALUES (?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?, NULL, NULL, NULL, ?, NULL, ?)
            """,
            [
                review_item_id,
                queue,
                EntityType(entity_type).value,
                stratum,
                reason_code,
                int(priority),
                left_ref,
                right_ref,
                candidate_pair_id,
                json.dumps(details, sort_keys=True) if details is not None else None,
                now,
                run_id,
            ],
        )
        return review_item_id

    def resolve_review_item(
        self,
        review_item_id: str,
        *,
        resolution_status: str,
        reviewer: str,
        note: str = "",
        run_id: str = "manual",
        policy_version: str = "2026-12-26.1",
        algorithm_version: str = "identity-p0-skeleton-0.1.0",
    ) -> str:
        row = self.con.execute(
            "SELECT entity_type, reason_code, status FROM review_item WHERE review_item_id = ?",
            [review_item_id],
        ).fetchone()
        if row is None:
            raise KeyError(f"Unknown review_item_id: {review_item_id!r}")
        if row[2] != "open":
            raise ValueError(
                f"review_item {review_item_id!r} already resolved with status {row[2]!r}"
            )
        now = _utcnow_naive()
        dec_id = self._append_decision(
            action="override",
            entity_type=row[0],
            reason_code=f"review_{resolution_status}",
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            actor=reviewer,
            details={"review_item_id": review_item_id, "orig_reason": row[1], "note": note},
            decided_at=now,
        )
        self.con.execute(
            """
            UPDATE review_item
            SET status = ?, resolution_decision_id = ?, reviewer = ?, resolution_note = ?, resolved_at = ?
            WHERE review_item_id = ?
            """,
            [resolution_status, dec_id, reviewer, note, now, review_item_id],
        )
        return dec_id

    def export_human_decisions(self, backup_dir: Path) -> dict[str, Path]:
        """Export manual_override and review_item as atomic append-only JSONL backups."""
        backup_dir.mkdir(parents=True, exist_ok=True)
        out_paths: dict[str, Path] = {}
        for table in ("manual_override", "review_item"):
            cur = self.con.execute(f"SELECT * FROM {table}")
            cols = [desc[0] for desc in cur.description]
            lines = []
            for row in cur.fetchall():
                rec = {}
                for k, v in zip(cols, row):
                    if isinstance(v, (datetime, date)):
                        rec[k] = v.isoformat()
                    else:
                        rec[k] = v
                lines.append(json.dumps(rec, ensure_ascii=False, sort_keys=True))
            dest = safe_join_under(backup_dir, f"{table}.jsonl")
            atomic_write_text(dest, ("\n".join(lines) + "\n") if lines else "")
            out_paths[table] = dest
        return out_paths

    def restore_human_decisions(self, backup_dir: Path) -> dict[str, int]:
        """Restore manual_override and review_item JSONL exports onto a rebuilt store.

        Validates JSONL keys against the table's DDL column allowlist.
        For review_item, upgrades an existing 'open' row to a resolved status from backup,
        and never overwrites an already-resolved row.
        """
        counts: dict[str, int] = {}
        allowed_cols_map = {
            "manual_override": tuple(
                r[0]
                for r in self.con.execute("DESCRIBE manual_override").fetchall()
            ),
            "review_item": tuple(
                r[0]
                for r in self.con.execute("DESCRIBE review_item").fetchall()
            ),
        }
        for table in ("manual_override", "review_item"):
            src = safe_join_under(backup_dir, f"{table}.jsonl")
            if not src.is_file():
                counts[table] = 0
                continue
            pk_col = "override_id" if table == "manual_override" else "review_item_id"
            allowed_cols = allowed_cols_map[table]
            allowed_set = set(allowed_cols)
            restored = 0
            text = src.read_text(encoding="utf-8")
            for line in text.splitlines():
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                unexpected = set(rec.keys()) - allowed_set
                if unexpected:
                    raise ValueError(
                        f"Unexpected column(s) in {table}.jsonl backup: {sorted(unexpected)}"
                    )
                exists = self.con.execute(
                    f"SELECT status FROM {table} WHERE {pk_col} = ?"
                    if table == "review_item"
                    else f"SELECT 1 FROM {table} WHERE {pk_col} = ?",
                    [rec[pk_col]],
                ).fetchone()
                if exists is not None:
                    if (
                        table == "review_item"
                        and exists[0] == "open"
                        and rec.get("status") not in (None, "open")
                    ):
                        self.con.execute(
                            """
                            UPDATE review_item
                            SET status = ?, resolution_decision_id = ?, reviewer = ?,
                                resolution_note = ?, resolved_at = ?
                            WHERE review_item_id = ?
                            """,
                            [
                                rec["status"],
                                rec.get("resolution_decision_id"),
                                rec.get("reviewer"),
                                rec.get("resolution_note"),
                                rec.get("resolved_at"),
                                rec[pk_col],
                            ],
                        )
                        restored += 1
                    continue
                cols = [c for c in allowed_cols if c in rec]
                placeholders = ", ".join("?" for _ in cols)
                self.con.execute(
                    f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders})",
                    [rec[c] for c in cols],
                )
                restored += 1
            counts[table] = restored
        return counts


def compute_store_fingerprint(store: IdentityStore) -> dict[str, Any]:
    """Snapshot counts used to verify 0-diff idempotent replay."""
    tables = ("entity", "source_ref_assertion", "redirect", "decision_log", "change_feed")
    return {
        t: int(store.con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
        for t in tables
    }


def apply_manual_overrides_after_rebuild(
    store: IdentityStore,
    overrides: Sequence[dict[str, Any]],
) -> int:
    """Re-apply backed-up manual overrides idempotently preserving exact IDs and history."""
    applied = 0
    for ov in sorted(overrides, key=lambda r: (r["created_at"], r["override_id"])):
        key = None
        if ov.get("source_system"):
            key = SourceRefKey(
                ov["source_system"],
                ov["source_id_type"],
                ov["source_scope"],
                ov["source_id"],
            )
        exists = store.con.execute(
            "SELECT 1 FROM manual_override WHERE override_id = ?",
            [ov["override_id"]],
        ).fetchone()
        if exists is None:
            store.record_manual_override(
                action=ov["action"],
                entity_type=ov["entity_type"],
                reason=ov["reason"],
                reviewer=ov["reviewer"],
                key=key,
                target_entity_id=ov.get("target_entity_id"),
                secondary_entity_id=ov.get("secondary_entity_id"),
                evidence_ref=ov.get("evidence_ref"),
                override_id=ov["override_id"],
                decision_id=ov.get("decision_id"),
                supersedes_override_id=ov.get("supersedes_override_id"),
                created_at=ov.get("created_at"),
            )
            applied += 1
    return applied
