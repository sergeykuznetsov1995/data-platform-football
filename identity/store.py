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

import ctypes
import gc
import json
from collections import defaultdict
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


def _glibc_malloc_trim() -> None:
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _bulk_insert_pyrows(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    cols: tuple[str, ...],
    rows: list[tuple[Any, ...]],
    *,
    chunk_size: int = 50_000,
) -> None:
    """Bulk-insert rows into DuckDB via PyArrow in bounded chunks."""
    if not rows:
        return
    import pyarrow as pa

    # Read DuckDB column types dynamically so all-NULL columns get exact types.
    type_map: dict[str, str] = {
        str(r[0]): str(r[1]).upper()
        for r in con.execute(f"DESCRIBE {table_name}").fetchall()
    }
    pa_types: list[pa.DataType] = []
    for col in cols:
        dt = type_map[col]
        if "BOOLEAN" in dt:
            pa_types.append(pa.bool_())
        elif "BIGINT" in dt:
            pa_types.append(pa.int64())
        elif "INTEGER" in dt or "INT" in dt:
            pa_types.append(pa.int32())
        elif "DOUBLE" in dt:
            pa_types.append(pa.float64())
        elif dt == "DATE":
            pa_types.append(pa.date32())
        elif "TIMESTAMP" in dt:
            pa_types.append(pa.timestamp("us"))
        else:
            pa_types.append(pa.string())

    reg_name = f"_dpf_bulk_{table_name}"
    col_list = ", ".join(cols)
    for start in range(0, len(rows), chunk_size):
        chunk = rows[start : start + chunk_size]
        arrays = [
            pa.array([row[idx] for row in chunk], type=pa_type)
            for idx, pa_type in enumerate(pa_types)
        ]
        tbl = pa.Table.from_arrays(arrays, names=list(cols))
        con.register(reg_name, tbl)
        try:
            con.execute(f"INSERT INTO {table_name} ({col_list}) SELECT {col_list} FROM {reg_name}")
        finally:
            con.unregister(reg_name)


_TABLE_INSERT_COLS: dict[str, tuple[str, ...]] = {
    "entity": (
        "entity_id", "entity_type", "status", "merged_into_id", "canonical_name",
        "gender", "age_group", "country_code", "is_provisional",
        "created_run_id", "created_at", "updated_at",
    ),
    "source_ref_assertion": (
        "assertion_id", "source_system", "source_id_type", "source_scope", "source_id",
        "entity_id", "entity_type", "status", "confidence_tier", "link_method",
        "calibrated_probability", "decision_id", "supersedes_assertion_id",
        "asserted_at", "run_id",
    ),
    "decision_log": (
        "decision_id", "action", "entity_type", "subject_entity_id", "target_entity_id",
        "source_system", "source_id_type", "source_scope", "source_id",
        "confidence_tier", "reason_code", "details_json",
        "policy_version", "algorithm_version", "run_id", "actor", "decided_at",
    ),
    "candidate_pair": (
        "candidate_pair_id", "run_id", "entity_type", "stratum",
        "left_source_system", "left_source_id_type", "left_source_scope", "left_source_id",
        "right_source_system", "right_source_id_type", "right_source_scope", "right_source_id",
        "raw_score", "calibrated_probability", "margin_vs_second",
        "confidence_tier", "veto_code", "decision_status", "features_json", "created_at",
    ),
    "evidence": (
        "evidence_id", "candidate_pair_id", "evidence_source", "evidence_type",
        "weight", "supports_link", "source_release_id", "payload_json", "recorded_at",
    ),
    "review_item": (
        "review_item_id", "queue", "entity_type", "stratum", "reason_code",
        "priority", "status", "left_ref", "right_ref", "candidate_pair_id",
        "details_json", "resolution_decision_id", "reviewer", "resolution_note",
        "created_at", "resolved_at", "run_id",
    ),
    "season_phase": (
        "phase_entity_id", "season_entity_id", "competition_entity_id",
        "canonical_season_key", "season_format", "phase_name", "phase_order",
        "start_date", "end_date", "parent_phase_entity_id", "updated_at",
    ),
    "club_team": (
        "team_entity_id", "club_entity_id", "team_kind", "gender", "age_group",
        "country_code", "display_name", "is_provisional", "confirmed_match_signatures", "updated_at",
    ),
    "canonical_match": (
        "match_entity_id", "competition_entity_id", "season_entity_id", "phase_entity_id",
        "home_team_entity_id", "away_team_entity_id", "match_date_utc", "kickoff_utc",
        "home_score_regular", "away_score_regular",
        "home_score_extra_time", "away_score_extra_time",
        "home_score_penalties", "away_score_penalties",
        "match_status", "is_neutral_venue", "stratum", "edge_case_tags_json",
        "confidence_tier", "created_run_id", "updated_at",
    ),
}


class BulkWriteBuffer:
    """In-memory batch buffer that flushes into DuckDB via PyArrow in a single chunk per table."""

    def __init__(self, store: "IdentityStore") -> None:
        self.store = store
        self.rows: dict[str, list[tuple[Any, ...]]] = {t: [] for t in _TABLE_INSERT_COLS}
        self.entity_meta: dict[str, tuple[str, datetime]] = {}
        self.review_keys: dict[tuple[str, str, str | None, str | None], str] = {}
        self.review_idx_by_id: dict[str, int] = {}
        self.season_phase_state: dict[str, tuple[Any, ...]] = {}
        self.club_team_state: dict[str, tuple[Any, ...]] = {}
        self.canonical_match_state: dict[str, tuple[Any, ...]] = {}
        self.dirty_updates: dict[str, set[str]] = {
            "season_phase": set(),
            "club_team": set(),
            "canonical_match": set(),
        }
        self.review_candidate_patch: dict[str, str] = {}

    def preload(self) -> None:
        for r in self.store.con.execute("SELECT entity_id, status, created_at FROM entity").fetchall():
            self.entity_meta[str(r[0])] = (str(r[1]), r[2])
        for r in self.store.con.execute(
            "SELECT queue, reason_code, left_ref, right_ref, review_item_id FROM review_item"
        ).fetchall():
            self.review_keys[(str(r[0]), str(r[1]), r[2], r[3])] = str(r[4])
        for r in self.store.con.execute(
            """
            SELECT phase_entity_id, season_entity_id, competition_entity_id,
                   canonical_season_key, season_format, phase_name, phase_order,
                   start_date, end_date, parent_phase_entity_id
            FROM season_phase
            """
        ).fetchall():
            self.season_phase_state[str(r[0])] = tuple(r[1:])
        for r in self.store.con.execute(
            """
            SELECT team_entity_id, club_entity_id, team_kind, gender, age_group,
                   country_code, display_name, is_provisional, confirmed_match_signatures
            FROM club_team
            """
        ).fetchall():
            self.club_team_state[str(r[0])] = tuple(r[1:])
        for r in self.store.con.execute(
            """
            SELECT match_entity_id, competition_entity_id, season_entity_id, phase_entity_id,
                   home_team_entity_id, away_team_entity_id, match_date_utc, kickoff_utc,
                   home_score_regular, away_score_regular,
                   home_score_extra_time, away_score_extra_time,
                   home_score_penalties, away_score_penalties,
                   match_status, is_neutral_venue, stratum, edge_case_tags_json, confidence_tier
            FROM canonical_match
            """
        ).fetchall():
            self.canonical_match_state[str(r[0])] = tuple(r[1:])

    def attach_review_candidate(self, review_item_id: str, candidate_pair_id: str) -> None:
        idx = self.review_idx_by_id.get(review_item_id)
        if idx is not None:
            row = list(self.rows["review_item"][idx])
            row[9] = candidate_pair_id
            self.rows["review_item"][idx] = tuple(row)
        else:
            self.review_candidate_patch[review_item_id] = candidate_pair_id

    def flush(self) -> None:
        con = self.store.con
        con.execute("BEGIN TRANSACTION")
        try:
            pk_cols = {
                "season_phase": "phase_entity_id",
                "club_team": "team_entity_id",
                "canonical_match": "match_entity_id",
            }
            for tbl, pk_set in self.dirty_updates.items():
                if pk_set:
                    pk_col = pk_cols[tbl]
                    pk_list = sorted(pk_set)
                    for i in range(0, len(pk_list), 500):
                        chunk = pk_list[i : i + 500]
                        placeholders = ", ".join("?" for _ in chunk)
                        con.execute(f"DELETE FROM {tbl} WHERE {pk_col} IN ({placeholders})", chunk)
                    pk_set.clear()
            for tbl in (
                "entity",
                "decision_log",
                "source_ref_assertion",
                "candidate_pair",
                "evidence",
                "review_item",
                "season_phase",
                "club_team",
                "canonical_match",
            ):
                if self.rows[tbl]:
                    _bulk_insert_pyrows(con, tbl, _TABLE_INSERT_COLS[tbl], self.rows[tbl])
                    self.rows[tbl].clear()
            self.review_idx_by_id.clear()
            for rev_id, cp_id in self.review_candidate_patch.items():
                con.execute(
                    "UPDATE review_item SET candidate_pair_id = ? WHERE review_item_id = ?",
                    [cp_id, rev_id],
                )
            self.review_candidate_patch.clear()
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise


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
        self._buffer: BulkWriteBuffer | None = None
        self._active_keys_index: tuple[Any, Any, dict[str, set[SourceRefKey]]] | None = None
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
        self._active_keys_index = None
        self.con.close()

    def trim_memory(self) -> None:
        """Flush dirty pages, drop cached indexes, and return freed arenas to the OS."""
        self._active_keys_index = None
        if self._buffer is not None or self.db_path == ":memory:":
            gc.collect()
            _glibc_malloc_trim()
            return
        try:
            self.con.execute("CHECKPOINT")
            try:
                self.con.execute("SET memory_limit = '128MB'")
            except duckdb.Error:
                pass
        finally:
            self.con.execute(f"SET memory_limit = '{self.memory_limit}'")
            gc.collect()
            _glibc_malloc_trim()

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
        row = (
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
        )
        if self._buffer is not None:
            self._buffer.rows["decision_log"].append(row)
            return decision_id
        self.con.execute(
            """
            INSERT INTO decision_log (
                decision_id, action, entity_type, subject_entity_id, target_entity_id,
                source_system, source_id_type, source_scope, source_id,
                confidence_tier, reason_code, details_json,
                policy_version, algorithm_version, run_id, actor, decided_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            list(row),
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
        row = (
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
        )
        if self._buffer is not None:
            self._buffer.rows["source_ref_assertion"].append(row)
            return assertion_id
        self.con.execute(
            """
            INSERT INTO source_ref_assertion (
                assertion_id, source_system, source_id_type, source_scope, source_id,
                entity_id, entity_type, status, confidence_tier, link_method,
                calibrated_probability, decision_id, supersedes_assertion_id,
                asserted_at, run_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            list(row),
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


# ---------------------------------------------------------------------------
# P1 Backbone Extensions (additive, backwards-compatible with P0 #2884)
# ---------------------------------------------------------------------------


def _json_dumps_opt(val: dict[str, Any] | list[Any] | None) -> str | None:
    if val is None:
        return None
    return json.dumps(val, ensure_ascii=False, sort_keys=True, default=str)


def _date_opt(val: date | str | None) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if len(s) >= 10:
        try:
            return date.fromisoformat(s[:10])
        except ValueError:
            return None
    return None


def _datetime_opt(val: datetime | str | None) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=None) if val.tzinfo is not None else val
    s = str(val).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.replace(tzinfo=None) if dt.tzinfo is not None else dt
    except ValueError:
        return None


ALL_IDENTITY_TABLES: tuple[str, ...] = (
    "entity",
    "source_ref_assertion",
    "redirect",
    "decision_log",
    "manual_override",
    "candidate_pair",
    "evidence",
    "review_item",
    "change_feed",
    "identity_manifest",
    "canonical_match",
    "club_team",
    "season_phase",
    "ref_reep_bridge",
)


def compute_full_store_fingerprint(store: IdentityStore) -> dict[str, int]:
    """Snapshot row counts across all 14 identity tables for 0-diff replay checks."""
    return {
        t: int(store.con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
        for t in ALL_IDENTITY_TABLES
    }


def record_candidate_pair(
    store: IdentityStore,
    *,
    run_id: str,
    entity_type: EntityType | str,
    left_key: SourceRefKey,
    right_key: SourceRefKey,
    confidence_tier: str,
    decision_status: str,
    stratum: str | None = None,
    raw_score: float | None = None,
    calibrated_probability: float | None = None,
    margin_vs_second: float | None = None,
    veto_code: str | None = None,
    features: dict[str, Any] | None = None,
    candidate_pair_id: str | None = None,
    created_at: datetime | None = None,
) -> str:
    """Insert a candidate_pair row and return its candidate_pair_id."""
    cid = candidate_pair_id or f"cnd_{str(ULID()).lower()}"
    ts = created_at or _utcnow_naive()
    row = (
        cid,
        run_id,
        EntityType(entity_type).value,
        stratum,
        left_key.source_system,
        left_key.source_id_type,
        left_key.source_scope,
        left_key.source_id,
        right_key.source_system,
        right_key.source_id_type,
        right_key.source_scope,
        right_key.source_id,
        raw_score,
        calibrated_probability,
        margin_vs_second,
        confidence_tier,
        veto_code,
        decision_status,
        _json_dumps_opt(features),
        ts,
    )
    if store._buffer is not None:
        store._buffer.rows["candidate_pair"].append(row)
        return cid
    store.con.execute(
        """
        INSERT INTO candidate_pair (
            candidate_pair_id, run_id, entity_type, stratum,
            left_source_system, left_source_id_type, left_source_scope, left_source_id,
            right_source_system, right_source_id_type, right_source_scope, right_source_id,
            raw_score, calibrated_probability, margin_vs_second,
            confidence_tier, veto_code, decision_status, features_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        list(row),
    )
    return cid


def record_evidence(
    store: IdentityStore,
    *,
    candidate_pair_id: str,
    evidence_source: str,
    evidence_type: str,
    supports_link: bool,
    weight: float | None = None,
    source_release_id: str | None = None,
    payload: dict[str, Any] | None = None,
    evidence_id: str | None = None,
    recorded_at: datetime | None = None,
) -> str:
    """Insert an evidence row linked to candidate_pair_id (or decision_id)."""
    eid = evidence_id or f"evd_{str(ULID()).lower()}"
    ts = recorded_at or _utcnow_naive()
    row = (
        eid,
        candidate_pair_id,
        evidence_source,
        evidence_type,
        weight,
        bool(supports_link),
        source_release_id,
        _json_dumps_opt(payload),
        ts,
    )
    if store._buffer is not None:
        store._buffer.rows["evidence"].append(row)
        return eid
    store.con.execute(
        """
        INSERT INTO evidence (
            evidence_id, candidate_pair_id, evidence_source, evidence_type,
            weight, supports_link, source_release_id, payload_json, recorded_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        list(row),
    )
    return eid


def add_review_item_deduped(
    store: IdentityStore,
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
) -> tuple[str, bool]:
    """Insert a review_item only if no row (open OR resolved) already exists for the tuple.

    Never duplicates an open review item and never re-opens a resolved review item.
    """
    if store._buffer is not None:
        rk = (queue, reason_code, left_ref, right_ref)
        if rk in store._buffer.review_keys:
            return store._buffer.review_keys[rk], False
        rev_id = f"rev_{str(ULID()).lower()}"
        now = _utcnow_naive()
        row_data = (
            rev_id, queue, EntityType(entity_type).value, stratum, reason_code,
            int(priority), "open", left_ref, right_ref, candidate_pair_id,
            _json_dumps_opt(details), None, None, None, now, None, run_id,
        )
        store._buffer.review_keys[rk] = rev_id
        store._buffer.review_idx_by_id[rev_id] = len(store._buffer.rows["review_item"])
        store._buffer.rows["review_item"].append(row_data)
        return rev_id, True
    existing = store.con.execute(
        """
        SELECT review_item_id
        FROM review_item
        WHERE queue = ?
          AND reason_code = ?
          AND left_ref IS NOT DISTINCT FROM ?
          AND right_ref IS NOT DISTINCT FROM ?
        LIMIT 1
        """,
        [queue, reason_code, left_ref, right_ref],
    ).fetchone()
    if existing is not None:
        return str(existing[0]), False
    rev_id = store.add_review_item(
        queue=queue,
        entity_type=entity_type,
        reason_code=reason_code,
        run_id=run_id,
        stratum=stratum,
        priority=priority,
        left_ref=left_ref,
        right_ref=right_ref,
        candidate_pair_id=candidate_pair_id,
        details=details,
    )
    return rev_id, True


def _entity_live_metadata(store: IdentityStore, entity_id: str) -> tuple[str, datetime] | None:
    if store._buffer is not None and entity_id in store._buffer.entity_meta:
        return store._buffer.entity_meta[entity_id]
    row = store.con.execute(
        "SELECT status, created_at FROM entity WHERE entity_id = ?",
        [entity_id],
    ).fetchone()
    if row is None:
        return None
    return str(row[0]), row[1]


def _resolve_redirect_chain(store: IdentityStore, entity_id: str) -> str:
    seen: set[str] = set()
    cur = entity_id
    while cur not in seen:
        seen.add(cur)
        nxt = store.resolve_redirect(cur)
        if nxt == cur:
            return cur
        cur = nxt
    return cur


def _latest_assertions_for_keys(
    store: IdentityStore,
    keys: Sequence[SourceRefKey],
) -> dict[SourceRefKey, dict[str, Any]]:
    if not keys:
        return {}
    result: dict[SourceRefKey, dict[str, Any]] = {}
    for key in keys:
        row = store.con.execute(
            """
            SELECT assertion_id, entity_id, entity_type, status, confidence_tier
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
        if row is not None:
            result[key] = {
                "assertion_id": str(row[0]),
                "entity_id": str(row[1]),
                "entity_type": str(row[2]),
                "status": str(row[3]),
                "confidence_tier": str(row[4]),
            }
    return result


def reconcile_cluster(
    store: IdentityStore,
    run_id: str,
    entity_type: EntityType | str,
    records: Sequence[SourceRefRecord],
    *,
    canonical_name: str | None = None,
    gender: str | None = None,
    age_group: str | None = None,
    country_code: str | None = None,
    is_provisional: bool = False,
    candidate_pairs: Sequence[dict[str, Any]] = (),
    evidence_items: Sequence[dict[str, Any]] = (),
    merge_meta: MergeCandidateMeta | None = None,
    reason_code: str = "cluster_resolved",
    policy_version: str = "2026-12-26.1",
    algorithm_version: str = "identity-p1-backbone-0.1.0",
    bypass_circuit_breaker: bool = False,
    proposed_merges_in_run: int = 1,
    existing_assertions_map: dict[SourceRefKey, dict[str, Any]] | None = None,
    redirect_map: dict[str, str] | None = None,
) -> tuple[str, dict[str, int]]:
    """Persist a resolved entity cluster idempotently against IdentityStore.

    Guarantees:
    - 0 writes when all keys are already active on the same live entity.
    - Never creates duplicate within-source IDs on one entity without manual override.
    - Every active assertion has a decision_log entry AND linked evidence row(s).
    - Redirect chains collapse deterministically (earliest created_at, smallest entity_id).
    """
    etype = EntityType(entity_type).value
    if not records:
        raise ValueError("reconcile_cluster requires at least one SourceRefRecord")

    # Deterministic dedup by exact SourceRefKey
    dedup: dict[SourceRefKey, SourceRefRecord] = {}
    for rec in sorted(records, key=lambda r: r.key):
        dedup[rec.key] = rec
    ordered_records = [dedup[k] for k in sorted(dedup)]

    # Within-source duplicate guard across incoming cluster members
    allow_same_src = bool(merge_meta and merge_meta.same_source_duplicate_override)
    if not allow_same_src:
        seen_ns: dict[tuple[str, str, str], str] = {}
        for rec in ordered_records:
            ns = (rec.key.source_system, rec.key.source_id_type, rec.key.source_scope)
            if ns in seen_ns and seen_ns[ns] != rec.key.source_id:
                raise VetoViolationError(
                    "same_source_duplicate_id",
                    f"Cluster contains duplicate IDs in namespace {ns}: "
                    f"{seen_ns[ns]!r} and {rec.key.source_id!r}",
                )
            seen_ns[ns] = rec.key.source_id

    if existing_assertions_map is not None:
        prev_map = {k: existing_assertions_map[k] for k in dedup if k in existing_assertions_map}
    else:
        prev_map = _latest_assertions_for_keys(store, list(dedup.keys()))

    def _follow(eid: str) -> str:
        if redirect_map is not None:
            seen: set[str] = set()
            cur = eid
            while cur in redirect_map and cur not in seen:
                seen.add(cur)
                cur = redirect_map[cur]
            return cur
        return _resolve_redirect_chain(store, eid)

    def _get_active_keys_by_eid() -> dict[str, set[SourceRefKey]]:
        cached = store._active_keys_index
        if (
            cached is not None
            and cached[0] is existing_assertions_map
            and cached[1] is redirect_map
        ):
            return cached[2]
        idx: dict[str, set[SourceRefKey]] = defaultdict(set)
        assert existing_assertions_map is not None
        for ek, ep in existing_assertions_map.items():
            if ep["status"] == "active":
                idx[_follow(ep["entity_id"])].add(ek)
        store._active_keys_index = (existing_assertions_map, redirect_map, idx)
        return idx

    # Identify live persisted entities referenced by cluster keys
    live_entities: dict[str, datetime] = {}
    for key, prev in prev_map.items():
        if prev["status"] in ("active", "stale"):
            live_eid = _follow(prev["entity_id"])
            if live_eid not in live_entities:
                meta_row = _entity_live_metadata(store, live_eid)
                if meta_row is not None and meta_row[0] in ("active", "provisional"):
                    live_entities[live_eid] = meta_row[1]

    # Fast zero-diff path: 1 live entity and every key is already active on it.
    if len(live_entities) == 1:
        only_eid = next(iter(live_entities))
        all_already_active = all(
            (k in prev_map and prev_map[k]["status"] == "active" and _follow(prev_map[k]["entity_id"]) == only_eid)
            for k in dedup
        )
        if all_already_active:
            return only_eid, {
                "created_entities": 0,
                "added_xrefs": 0,
                "reactivated_xrefs": 0,
                "merges": 0,
                "evidence_rows": 0,
                "unchanged": len(ordered_records),
            }

    stats = {
        "created_entities": 0,
        "added_xrefs": 0,
        "reactivated_xrefs": 0,
        "merges": 0,
        "evidence_rows": 0,
        "unchanged": 0,
    }
    now = _utcnow_naive()

    # Determine canonical target entity_id
    if not live_entities:
        target_eid = allocate_entity_id(etype)
        first_rec = ordered_records[0]
        ent_status = "provisional" if is_provisional else "active"
        ent_row = (
            target_eid,
            etype,
            ent_status,
            None,
            canonical_name if canonical_name is not None else first_rec.canonical_name,
            gender if gender is not None else first_rec.gender,
            age_group if age_group is not None else first_rec.age_group,
            country_code if country_code is not None else first_rec.country_code,
            bool(is_provisional),
            run_id,
            now,
            now,
        )
        if store._buffer is not None:
            store._buffer.rows["entity"].append(ent_row)
            store._buffer.entity_meta[target_eid] = (ent_status, now)
        else:
            store.con.execute(
                """
                INSERT INTO entity (
                    entity_id, entity_type, status, merged_into_id, canonical_name,
                    gender, age_group, country_code, is_provisional,
                    created_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                list(ent_row),
            )
        stats["created_entities"] += 1
    else:
        # Earliest created_at wins, tiebreak deterministically by smallest entity_id
        ordered_live = sorted(live_entities.items(), key=lambda item: (item[1], item[0]))
        target_eid = ordered_live[0][0]
        if len(ordered_live) > 1 and store._buffer is not None:
            store._buffer.flush()
        active_idx = _get_active_keys_by_eid() if existing_assertions_map is not None else None
        for other_eid, _ in ordered_live[1:]:
            if other_eid == target_eid:
                continue
            store.merge_entities(
                run_id,
                other_eid,
                target_eid,
                reason=reason_code,
                meta=merge_meta,
                policy_version=policy_version,
                algorithm_version=algorithm_version,
                bypass_circuit_breaker=bypass_circuit_breaker,
                proposed_merges_in_run=proposed_merges_in_run,
            )
            if store._buffer is not None:
                store._buffer.entity_meta[other_eid] = ("merged", now)
            if redirect_map is not None:
                redirect_map[other_eid] = target_eid
                for k_old, k_cur in list(redirect_map.items()):
                    if k_cur == other_eid:
                        redirect_map[k_old] = target_eid
            if active_idx is not None:
                moved = active_idx.pop(other_eid, None)
                if moved:
                    active_idx[target_eid].update(moved)
            stats["merges"] += 1

    # Persist candidate_pairs and attached evidence once when mutating the cluster
    pair_ids_by_tag: dict[str, str] = {}
    default_pair_id: str | None = None
    for idx, cp in enumerate(candidate_pairs):
        cp_id = record_candidate_pair(
            store,
            run_id=run_id,
            entity_type=etype,
            left_key=cp["left_key"],
            right_key=cp["right_key"],
            confidence_tier=cp.get("confidence_tier", "B"),
            decision_status=cp.get("decision_status", "accepted"),
            stratum=cp.get("stratum"),
            raw_score=cp.get("raw_score"),
            calibrated_probability=cp.get("calibrated_probability"),
            margin_vs_second=cp.get("margin_vs_second"),
            veto_code=cp.get("veto_code"),
            features=cp.get("features"),
            created_at=now,
        )
        tag = cp.get("tag") or f"{idx}"
        pair_ids_by_tag[tag] = cp_id
        if default_pair_id is None:
            default_pair_id = cp_id

    for ev in evidence_items:
        tag = ev.get("pair_tag")
        ev_cp_id = ev.get("candidate_pair_id") or (pair_ids_by_tag.get(tag) if tag is not None else None) or default_pair_id
        if ev_cp_id is None:
            continue
        record_evidence(
            store,
            candidate_pair_id=ev_cp_id,
            evidence_source=ev["evidence_source"],
            evidence_type=ev["evidence_type"],
            supports_link=bool(ev.get("supports_link", True)),
            weight=ev.get("weight"),
            source_release_id=ev.get("source_release_id"),
            payload=ev.get("payload"),
            recorded_at=now,
        )
        stats["evidence_rows"] += 1

    # Check within-source duplicate collision against already-active keys on target_eid
    # Brand-new entities have zero prior active keys — skip the lookup completely.
    if not allow_same_src and stats["created_entities"] == 0:
        existing_key_by_ns: dict[tuple[str, str, str], str] = {}
        if existing_assertions_map is not None:
            active_idx = _get_active_keys_by_eid()
            for ek in active_idx.get(target_eid, ()):
                ep = existing_assertions_map.get(ek)
                if ep is not None and ep["status"] == "active" and _follow(ep["entity_id"]) == target_eid:
                    existing_key_by_ns[(ek.source_system, ek.source_id_type, ek.source_scope)] = ek.source_id
        else:
            rows = store.con.execute(
                """
                SELECT source_system, source_id_type, source_scope, source_id
                FROM source_ref_current
                WHERE entity_id = ?
                """,
                [target_eid],
            ).fetchall()
            for r in rows:
                existing_key_by_ns[(str(r[0]), str(r[1]), str(r[2]))] = str(r[3])
        for rec in ordered_records:
            ns = (rec.key.source_system, rec.key.source_id_type, rec.key.source_scope)
            if ns in existing_key_by_ns and existing_key_by_ns[ns] != rec.key.source_id:
                raise VetoViolationError(
                    "same_source_duplicate_id",
                    f"Target entity {target_eid} already holds {ns}={existing_key_by_ns[ns]!r}, "
                    f"cannot add {rec.key.source_id!r} without manual override.",
                )

    for rec in ordered_records:
        prev = prev_map.get(rec.key)
        if prev is not None and prev["status"] == "active" and _follow(prev["entity_id"]) == target_eid:
            stats["unchanged"] += 1
            continue

        if prev is not None and prev["status"] == "stale":
            action = "reactivate_xref"
            dec_reason = "source_id_reappeared"
            supersedes = prev["assertion_id"]
            stats["reactivated_xrefs"] += 1
        elif stats["created_entities"] > 0 and prev is None and len(ordered_records) == 1:
            action = "create_entity"
            dec_reason = reason_code
            supersedes = None
        else:
            action = "create_entity" if (stats["created_entities"] > 0 and prev is None and rec is ordered_records[0]) else "add_xref"
            dec_reason = reason_code
            supersedes = prev["assertion_id"] if prev is not None else None
            if action == "add_xref":
                stats["added_xrefs"] += 1

        details: dict[str, Any] = {"link_method": rec.link_method}
        if default_pair_id is not None:
            details["evidence_candidate_pair_id"] = default_pair_id

        dec_id = store._append_decision(
            action=action,
            entity_type=etype,
            reason_code=dec_reason,
            policy_version=policy_version,
            algorithm_version=algorithm_version,
            run_id=run_id,
            subject_entity_id=target_eid,
            target_entity_id=target_eid,
            key=rec.key,
            confidence_tier=rec.confidence_tier,
            details=details,
            decided_at=now,
        )
        # Ensure 100% of active assertions have an evidence record even for standalone anchors.
        if default_pair_id is None:
            record_evidence(
                store,
                candidate_pair_id=dec_id,
                evidence_source="source_observation",
                evidence_type="silver_source_anchor",
                supports_link=True,
                weight=rec.calibrated_probability if rec.calibrated_probability is not None else 1.0,
                payload={"source_ref": rec.key.as_token(), "link_method": rec.link_method},
                recorded_at=now,
            )
            stats["evidence_rows"] += 1
        ast_id = store._append_assertion(
            key=rec.key,
            entity_id=target_eid,
            entity_type=etype,
            status="active",
            confidence_tier=rec.confidence_tier,
            link_method=rec.link_method,
            calibrated_probability=rec.calibrated_probability,
            decision_id=dec_id,
            supersedes_assertion_id=supersedes,
            run_id=run_id,
            asserted_at=now,
        )
        if existing_assertions_map is not None:
            existing_assertions_map[rec.key] = {
                "assertion_id": ast_id,
                "entity_id": target_eid,
                "entity_type": etype,
                "status": "active",
                "confidence_tier": rec.confidence_tier,
            }
            if (
                store._active_keys_index is not None
                and store._active_keys_index[0] is existing_assertions_map
                and store._active_keys_index[1] is redirect_map
            ):
                aidx = store._active_keys_index[2]
                if prev is not None:
                    old_live = _follow(prev["entity_id"])
                    if old_live != target_eid and old_live in aidx:
                        aidx[old_live].discard(rec.key)
                aidx[target_eid].add(rec.key)

    return target_eid, stats


def upsert_season_phase(
    store: IdentityStore,
    *,
    phase_entity_id: str,
    season_entity_id: str,
    competition_entity_id: str,
    canonical_season_key: str,
    season_format: str,
    phase_name: str,
    phase_order: int | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    parent_phase_entity_id: str | None = None,
) -> bool:
    """Insert or update a season_phase row only if non-timestamp attributes changed."""
    s_date = _date_opt(start_date)
    e_date = _date_opt(end_date)
    desired = (
        season_entity_id,
        competition_entity_id,
        canonical_season_key,
        season_format,
        phase_name,
        phase_order,
        s_date,
        e_date,
        parent_phase_entity_id,
    )
    if store._buffer is not None:
        prev = store._buffer.season_phase_state.get(phase_entity_id)
        if prev == desired:
            return False
        now = _utcnow_naive()
        if prev is not None:
            store._buffer.dirty_updates["season_phase"].add(phase_entity_id)
            store._buffer.rows["season_phase"] = [
                r for r in store._buffer.rows["season_phase"] if r[0] != phase_entity_id
            ]
        store._buffer.season_phase_state[phase_entity_id] = desired
        store._buffer.rows["season_phase"].append((phase_entity_id, *desired, now))
        return True
    row = store.con.execute(
        """
        SELECT season_entity_id, competition_entity_id, canonical_season_key,
               season_format, phase_name, phase_order, start_date, end_date,
               parent_phase_entity_id
        FROM season_phase
        WHERE phase_entity_id = ?
        """,
        [phase_entity_id],
    ).fetchone()
    if row is not None and tuple(row) == desired:
        return False
    now = _utcnow_naive()
    if row is None:
        store.con.execute(
            """
            INSERT INTO season_phase (
                phase_entity_id, season_entity_id, competition_entity_id,
                canonical_season_key, season_format, phase_name, phase_order,
                start_date, end_date, parent_phase_entity_id, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [phase_entity_id, *desired, now],
        )
    else:
        store.con.execute(
            """
            UPDATE season_phase
            SET season_entity_id = ?, competition_entity_id = ?, canonical_season_key = ?,
                season_format = ?, phase_name = ?, phase_order = ?, start_date = ?,
                end_date = ?, parent_phase_entity_id = ?, updated_at = ?
            WHERE phase_entity_id = ?
            """,
            [*desired, now, phase_entity_id],
        )
    return True


def upsert_club_team(
    store: IdentityStore,
    *,
    team_entity_id: str,
    club_entity_id: str | None,
    team_kind: str,
    gender: str,
    age_group: str,
    country_code: str | None,
    display_name: str,
    is_provisional: bool = False,
    confirmed_match_signatures: int = 0,
) -> bool:
    """Insert or update a club_team row only if non-timestamp attributes changed."""
    desired = (
        club_entity_id,
        team_kind,
        gender,
        age_group,
        country_code,
        display_name,
        bool(is_provisional),
        int(confirmed_match_signatures),
    )
    if store._buffer is not None:
        prev = store._buffer.club_team_state.get(team_entity_id)
        if prev == desired:
            return False
        now = _utcnow_naive()
        if prev is not None:
            store._buffer.dirty_updates["club_team"].add(team_entity_id)
            store._buffer.rows["club_team"] = [
                r for r in store._buffer.rows["club_team"] if r[0] != team_entity_id
            ]
        store._buffer.club_team_state[team_entity_id] = desired
        store._buffer.rows["club_team"].append((team_entity_id, *desired, now))
        return True
    row = store.con.execute(
        """
        SELECT club_entity_id, team_kind, gender, age_group, country_code,
               display_name, is_provisional, confirmed_match_signatures
        FROM club_team
        WHERE team_entity_id = ?
        """,
        [team_entity_id],
    ).fetchone()
    if row is not None and tuple(row) == desired:
        return False
    now = _utcnow_naive()
    if row is None:
        store.con.execute(
            """
            INSERT INTO club_team (
                team_entity_id, club_entity_id, team_kind, gender, age_group,
                country_code, display_name, is_provisional, confirmed_match_signatures, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [team_entity_id, *desired, now],
        )
    else:
        store.con.execute(
            """
            UPDATE club_team
            SET club_entity_id = ?, team_kind = ?, gender = ?, age_group = ?,
                country_code = ?, display_name = ?, is_provisional = ?,
                confirmed_match_signatures = ?, updated_at = ?
            WHERE team_entity_id = ?
            """,
            [*desired, now, team_entity_id],
        )
    return True


def upsert_canonical_match(
    store: IdentityStore,
    *,
    match_entity_id: str,
    competition_entity_id: str | None,
    season_entity_id: str | None,
    phase_entity_id: str | None,
    home_team_entity_id: str | None,
    away_team_entity_id: str | None,
    match_date_utc: date | str,
    kickoff_utc: datetime | str | None,
    home_score_regular: int | None,
    away_score_regular: int | None,
    home_score_extra_time: int | None,
    away_score_extra_time: int | None,
    home_score_penalties: int | None,
    away_score_penalties: int | None,
    match_status: str,
    is_neutral_venue: bool,
    stratum: str | None,
    edge_case_tags: dict[str, Any] | list[Any] | None,
    confidence_tier: str,
    created_run_id: str,
) -> bool:
    """Insert or update a canonical_match row only if non-timestamp attributes changed."""
    m_date = _date_opt(match_date_utc)
    if m_date is None:
        raise ValueError(f"canonical_match requires valid match_date_utc, got {match_date_utc!r}")
    ko_ts = _datetime_opt(kickoff_utc)
    tags_json = _json_dumps_opt(edge_case_tags)
    desired = (
        competition_entity_id,
        season_entity_id,
        phase_entity_id,
        home_team_entity_id,
        away_team_entity_id,
        m_date,
        ko_ts,
        home_score_regular,
        away_score_regular,
        home_score_extra_time,
        away_score_extra_time,
        home_score_penalties,
        away_score_penalties,
        match_status,
        bool(is_neutral_venue),
        stratum,
        tags_json,
        confidence_tier,
    )
    if store._buffer is not None:
        prev = store._buffer.canonical_match_state.get(match_entity_id)
        if prev == desired:
            return False
        now = _utcnow_naive()
        if prev is not None:
            store._buffer.dirty_updates["canonical_match"].add(match_entity_id)
            store._buffer.rows["canonical_match"] = [
                r for r in store._buffer.rows["canonical_match"] if r[0] != match_entity_id
            ]
        store._buffer.canonical_match_state[match_entity_id] = desired
        store._buffer.rows["canonical_match"].append((match_entity_id, *desired, created_run_id, now))
        return True
    row = store.con.execute(
        """
        SELECT competition_entity_id, season_entity_id, phase_entity_id,
               home_team_entity_id, away_team_entity_id, match_date_utc, kickoff_utc,
               home_score_regular, away_score_regular,
               home_score_extra_time, away_score_extra_time,
               home_score_penalties, away_score_penalties,
               match_status, is_neutral_venue, stratum, edge_case_tags_json, confidence_tier
        FROM canonical_match
        WHERE match_entity_id = ?
        """,
        [match_entity_id],
    ).fetchone()
    if row is not None and tuple(row) == desired:
        return False
    now = _utcnow_naive()
    if row is None:
        store.con.execute(
            """
            INSERT INTO canonical_match (
                match_entity_id, competition_entity_id, season_entity_id, phase_entity_id,
                home_team_entity_id, away_team_entity_id, match_date_utc, kickoff_utc,
                home_score_regular, away_score_regular,
                home_score_extra_time, away_score_extra_time,
                home_score_penalties, away_score_penalties,
                match_status, is_neutral_venue, stratum, edge_case_tags_json,
                confidence_tier, created_run_id, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [match_entity_id, *desired, created_run_id, now],
        )
    else:
        store.con.execute(
            """
            UPDATE canonical_match
            SET competition_entity_id = ?, season_entity_id = ?, phase_entity_id = ?,
                home_team_entity_id = ?, away_team_entity_id = ?, match_date_utc = ?,
                kickoff_utc = ?, home_score_regular = ?, away_score_regular = ?,
                home_score_extra_time = ?, away_score_extra_time = ?,
                home_score_penalties = ?, away_score_penalties = ?,
                match_status = ?, is_neutral_venue = ?, stratum = ?,
                edge_case_tags_json = ?, confidence_tier = ?, updated_at = ?
            WHERE match_entity_id = ?
            """,
            [*desired, now, match_entity_id],
        )
    return True


def verify_backbone_invariants(store: IdentityStore) -> dict[str, Any]:
    """Verify hard P1 invariants in DuckDB and return detailed audit counts."""
    active_total = int(
        store.con.execute("SELECT COUNT(*) FROM source_ref_current").fetchone()[0]
    )
    active_with_decision = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM source_ref_current AS s
            INNER JOIN decision_log AS d
                ON d.decision_id = s.decision_id
            """
        ).fetchone()[0]
    )
    active_with_evidence = int(
        store.con.execute(
            """
            WITH ev_ids AS (
                SELECT DISTINCT candidate_pair_id FROM evidence
            )
            SELECT COUNT(*)
            FROM source_ref_current AS s
            INNER JOIN decision_log AS d
                ON d.decision_id = s.decision_id
            LEFT JOIN ev_ids AS e1
                ON e1.candidate_pair_id = d.decision_id
            LEFT JOIN ev_ids AS e2
                ON e2.candidate_pair_id = json_extract_string(d.details_json, '$.evidence_candidate_pair_id')
            WHERE e1.candidate_pair_id IS NOT NULL
               OR e2.candidate_pair_id IS NOT NULL
            """
        ).fetchone()[0]
    )
    # Gender / age / team_kind consistency between entity and club_team
    gender_age_team_kind_violations = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM club_team AS ct
            INNER JOIN entity AS e
                ON e.entity_id = ct.team_entity_id
            WHERE (
                ct.gender IN ('male', 'female')
                AND e.gender IN ('male', 'female')
                AND ct.gender <> e.gender
            )
            OR (
                ct.age_group <> 'unknown'
                AND COALESCE(e.age_group, 'unknown') <> 'unknown'
                AND ct.age_group <> e.age_group
            )
            OR (
                ct.team_kind = 'national' AND ct.club_entity_id IS NOT NULL
            )
            """
        ).fetchone()[0]
    )
    # Self-play matches or cross-gender/age teams in the same canonical match
    match_team_violations = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM canonical_match AS m
            LEFT JOIN club_team AS ht ON ht.team_entity_id = m.home_team_entity_id
            LEFT JOIN club_team AS awt ON awt.team_entity_id = m.away_team_entity_id
            WHERE (m.home_team_entity_id IS NOT NULL AND m.home_team_entity_id = m.away_team_entity_id)
               OR (ht.gender IN ('male', 'female') AND awt.gender IN ('male', 'female') AND ht.gender <> awt.gender)
               OR (ht.age_group NOT IN ('unknown') AND awt.age_group NOT IN ('unknown') AND ht.age_group <> awt.age_group
                   AND NOT (ht.age_group = 'reserve' AND awt.age_group = 'senior')
                   AND NOT (ht.age_group = 'senior' AND awt.age_group = 'reserve'))
            """
        ).fetchone()[0]
    )
    same_source_dup_violations = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT entity_id, source_system, source_id_type, source_scope, COUNT(DISTINCT source_id) AS n
                FROM source_ref_current
                GROUP BY 1, 2, 3, 4
                HAVING COUNT(DISTINCT source_id) > 1
            ) AS d
            WHERE NOT EXISTS (
                SELECT 1
                FROM manual_override AS ov
                WHERE ov.action = 'link'
                  AND ov.target_entity_id = d.entity_id
            )
            """
        ).fetchone()[0]
    )
    broken_redirect_chains = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM redirect AS r
            INNER JOIN redirect AS r2
                ON r2.old_entity_id = r.current_entity_id
            """
        ).fetchone()[0]
    )
    reused_entity_ids = int(
        store.con.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT entity_id, COUNT(*) AS n
                FROM entity
                GROUP BY 1
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )
    return {
        "active_assertions_total": active_total,
        "active_assertions_with_decision_id": active_with_decision,
        "active_assertions_with_evidence": active_with_evidence,
        "decision_coverage": 1.0 if active_total == 0 else active_with_decision / active_total,
        "evidence_coverage": 1.0 if active_total == 0 else active_with_evidence / active_total,
        "gender_age_team_kind_violations": gender_age_team_kind_violations + match_team_violations,
        "same_source_duplicate_violations": same_source_dup_violations,
        "broken_redirect_chains": broken_redirect_chains,
        "reused_entity_ids": reused_entity_ids,
        "all_ok": (
            active_with_decision == active_total
            and active_with_evidence == active_total
            and gender_age_team_kind_violations == 0
            and match_team_violations == 0
            and same_source_dup_violations == 0
            and broken_redirect_chains == 0
            and reused_entity_ids == 0
        ),
    }
