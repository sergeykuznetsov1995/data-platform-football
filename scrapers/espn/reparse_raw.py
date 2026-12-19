"""Reparse a frozen summary ledger without creating an ESPN client.

Run with --dry-run first. Writes require exclusive ownership of the selected
matches: the four child-to-match commits are not a cross-table transaction.
``--resume-state FILE`` records each committed batch so that a ``--write``
stopped by a restart continues with the first batch that is not in the file.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime, timezone
import csv
import fcntl
import hashlib
import io
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import uuid

from .bronze_rows import BatchStamp, MatchPayload, RawRef, batch_rows
from .bronze_schema import (
    BRONZE_DATABASE,
    MATCH_TABLE,
    NATURAL_KEYS,
    TABLES,
    ensure_bronze_tables,
)
from .bronze_writer import TournamentBatch, carry_deep_rows, delete_filter, write_tournament_batch
from .denominator import load_denominator
from .editions_store import load as load_editions
from .history import duplicate_owners, mark_duplicates
from .parser_contracts import PARSER_VERSION, SummaryDisposition
from .parser_common import EspnParseError
from .raw_store import EspnRawStore, RawStoreError
from .recheck import DOWNGRADE_REJECTED, compare_parts, summary_parts
from .schedule_parser import schedule_row_from_header
from .summary_parser import parse_summary
from .trino_manager import extract_pyiceberg_writer, scan_pyiceberg_rows
from .wave import BronzeMatch, _MATCH_COLUMNS, build_competition

PARTS = (
    "lineup",
    "player_stats",
    "formations",
    "key_events",
    "commentary",
    "referee",
    "linescores",
    "season_context",
    "group",
    "officials",
    "substitution_pairs",
)


def raw_parts(body):
    """Presence in each raw section, even when a neighbouring one is malformed."""

    def mapping(value):
        return value if isinstance(value, dict) else {}

    def objects(value):
        return (
            [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []
        )

    data = mapping(json.loads(body))
    rosters = objects(data.get("rosters"))
    competitions = objects(mapping(data.get("header")).get("competitions"))
    sides = objects(competitions[0].get("competitors")) if competitions else []
    season = mapping(mapping(data.get("header")).get("season"))
    officials = objects(mapping(data.get("gameInfo")).get("officials"))
    referee = False
    for official in officials:
        position = mapping(official.get("position"))
        label = position.get("name", position.get("displayName"))
        labelled = isinstance(label, str) and label.upper() in {
            "REFEREE",
            "MATCH REFEREE",
        }
        if official.get("order") == 1 or labelled:
            referee |= bool(official.get("fullName") or official.get("displayName"))
    return {
        "lineup": any(objects(r.get("roster")) for r in rosters),
        "player_stats": any(
            p.get("statistics") or p.get("stats")
            for r in rosters
            for p in objects(r.get("roster"))
        ),
        "formations": any(r.get("formation") for r in rosters),
        "key_events": bool(objects(data.get("keyEvents"))),
        "commentary": bool(objects(data.get("commentary"))),
        "referee": referee,
        "linescores": any(s.get("linescores") for s in sides),
        "season_context": bool(season.get("type")),
        "group": bool(competitions and competitions[0].get("altGameNote")),
        "officials": bool(officials),
        "substitution_pairs": any(
            p.get("subbedInFor") or p.get("subbedOutFor")
            for r in rosters
            for p in objects(r.get("roster"))
        ),
    }


def parsed_parts(summary):
    return {
        "lineup": bool(summary.lineup),
        "player_stats": bool(summary_parts(summary)["player_stats"]),
        "formations": any(r.formation for r in summary.matchsheet),
        "key_events": any(r.kind == "key_event" for r in summary.events),
        "commentary": any(r.kind == "commentary" for r in summary.events),
        "referee": any(r.referee for r in summary.matchsheet),
        "linescores": any(
            any(getattr(r, c) is not None for c in ("score_h1", "score_h2", "score_et"))
            for r in summary.matchsheet
        ),
        # A context is only kept when the type id and both edition dates
        # survived the parse (#2108).
        "season_context": (
            summary.season_type_id is not None
            and summary.season_start_date is not None
            and summary.season_end_date is not None
        ),
        "group": bool(summary.group_name),
        "officials": summary.officials_json is not None,
        "substitution_pairs": any(
            r.replaced_athlete_id is not None for r in summary.lineup
        ),
    }


def _read_tables(trino, slug, year, event_ids):
    event_ids = list(event_ids)
    pywriter = extract_pyiceberg_writer(trino)
    if pywriter is not None:
        from pyiceberg.expressions import And, EqualTo, In

        ids = sorted({int(eid) for eid in event_ids})
        if not ids:
            return {}
        expr = And(
            EqualTo("competition_slug", slug),
            EqualTo("season_year", int(year)),
            In("event_id", ids),
        )
        rows = {
            table: scan_pyiceberg_rows(
                pywriter,
                BRONZE_DATABASE,
                table,
                columns=schema.names,
                row_filter_expr=expr,
                missing_ok=True,
            )
            for table, schema in TABLES.items()
        }
    else:
        scope = delete_filter(slug, year, event_ids)
        rows = {
            table: [
                dict(zip(schema.names, row))
                for row in trino.execute_query(
                    f"SELECT {', '.join(schema.names)} FROM iceberg.bronze.{table} WHERE {scope}"
                )
            ]
            for table, schema in TABLES.items()
        }
    before = {}
    for table, table_rows in rows.items():
        for row in table_rows:
            entry = before.setdefault(row["event_id"], {name: [] for name in TABLES})
            entry[table].append(row)
    return before


def _loses_json(before, after):
    """Keep stored substitution facts; list order alone is not a loss."""
    if isinstance(before, dict):
        return not isinstance(after, dict) or any(
            key not in after or _loses_json(value, after[key])
            for key, value in before.items()
        )
    if isinstance(before, list):
        if not isinstance(after, list):
            return True
        remaining = list(after)
        for value in before:
            for index, candidate in enumerate(remaining):
                if not _loses_json(value, candidate):
                    remaining.pop(index)
                    break
            else:
                return True
        return False
    return before != after


def _loses_rows(before, after):
    """Check actual Bronze cells, including both event kinds and match facts.

    Counts alone miss losses within one team/athlete or event kind. A present
    value may change, but may not disappear from its natural key. Opaque
    substitution facts are retained conservatively, including their values.
    """
    ignored = {"reason", "anomalies", "duplicate_of"}
    for table, old_rows in before.items():
        keys = NATURAL_KEYS[table]
        indexed = {tuple(r[k] for k in keys): r for r in after[table]}
        if len(indexed) != len(after[table]):
            return True
        for old in old_rows:
            new = indexed.get(tuple(old[k] for k in keys))
            if new is None:
                return True
            for name, value in old.items():
                if (
                    name.startswith("_")
                    or name in ignored
                    or name in {"raw_uri", "raw_sha256", "parser_version"}
                ):
                    continue
                if value is not None and new.get(name) is None:
                    return True
                if name == "athlete_ids" and value is not None:
                    if not set(json.loads(value)).issubset(json.loads(new[name])):
                        return True
                if name == "substitutions_json" and value is not None:
                    if _loses_json(json.loads(value), json.loads(new[name])):
                        return True
    return False


def _prepare_write(payload, competition, edition, store, before=None):
    if before is None:
        before = {table: [] for table in TABLES}
    matches = before[MATCH_TABLE]
    if len(matches) > 1:
        raise ValueError("duplicate Bronze match")
    if matches:
        row = matches[0]
        known = BronzeMatch.from_row([row[name] for name in _MATCH_COLUMNS])
        schedule = known.schedule_row(competition, edition)
        # Revalidate the selected body against the current schedule identity.
        body = store.load_exact(payload.raw.raw_uri, payload.raw.raw_sha256)
        summary = parse_summary(
            body, competition=competition, edition=edition, event=schedule
        )
        if summary.disposition is SummaryDisposition.SOURCE_MALFORMED:
            raise ValueError("candidate incompatible with current schedule")
        payload = MatchPayload(
            schedule,
            summary,
            payload.raw,
            first_published_at=known.first_published_at,
            status_checked_at=known.status_checked_at,
            rechecked_at=known.rechecked_at,
        )
        if known.summary_captured:
            old_body = store.load_exact(known.raw_uri, known.raw_sha256)
            old = parse_summary(
                old_body, competition=competition, edition=edition, event=schedule
            )
            if old.disposition is SummaryDisposition.SOURCE_MALFORMED:
                raise ValueError("cannot verify previous summary")
            if compare_parts(old, summary) == DOWNGRADE_REJECTED:
                raise ValueError("downgrade_rejected: summary parts")
    after = batch_rows(
        [payload], stamp=BatchStamp("preview", datetime.now(timezone.utc))
    )
    carry_deep_rows(before, after)
    if _loses_rows(before, after):
        raise ValueError("downgrade_rejected: actual Bronze cells")
    return payload


def _aggregate(records):
    by_event = defaultdict(list)
    for record in records:
        if record["outcome"] != "outside_registry":
            by_event[record["event_id"]].append(record)
    count = len(by_event)
    parts = {}
    outcomes = {
        outcome: sum(r["outcome"] == outcome for r in records)
        for outcome in sorted({r["outcome"] for r in records})
    }
    for part in PARTS:
        raw = sum(any(r["raw_any"][part] for r in group) for group in by_event.values())
        selected = sum(
            any(r.get("raw", {}).get(part, False) for r in group)
            for group in by_event.values()
        )
        parsed = sum(
            any(r.get("parsed", {}).get(part, False) for r in group)
            for group in by_event.values()
        )
        parts[part] = {
            "raw": raw,
            "raw_selected": selected,
            "parsed": parsed,
            "raw_share": raw / count if count else None,
            "parsed_share": parsed / count if count else None,
        }
    return {
        "matches": len({r["event_id"] for r in records}),
        "comparison_matches": count,
        "selected_matches": sum(
            any("selected_sha256" in r for r in group) for group in by_event.values()
        ),
        "parts": parts,
        "outcomes": outcomes,
        "errors": sum(len(r.get("errors", [])) for r in records),
        "anomalous_matches": sum(
            any(r.get("anomalies") for r in group) for group in by_event.values()
        ),
        "raw_lineup_event_ids": sorted(
            event_id
            for event_id, group in by_event.items()
            if any(r["raw_any"]["lineup"] for r in group)
        ),
    }


def _code_sha(value):
    value = (
        value
        or os.environ.get("ESPN_DEPLOY_GIT_SHA")
        or os.environ.get("RELEASE_COMMIT")
    )
    if not value:
        try:
            value = subprocess.check_output(
                ["git", "rev-parse", "HEAD"],
                text=True,
                stderr=subprocess.DEVNULL,
                cwd=Path(__file__).resolve().parents[2],
                timeout=5,
            ).strip()
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError(
                "code SHA required: --code-sha or ESPN_DEPLOY_GIT_SHA"
            ) from exc
    if not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError("code SHA must contain 40 lowercase hexadecimal characters")
    return value


def _open_checkpoint(path):
    """The checkpoint belongs to one writer for the whole run.

    The lock lives on the open file: a second ``--write`` naming the same
    state, say a restart while the old writer is still alive, is refused
    instead of interleaving its lines with another writer's.
    """
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        raise ValueError(f"resume state is held by another writer: {path}") from exc
    return fd


def _append_checkpoint(fd, entry):
    """One durable line per committed batch of a ``--resume-state`` run.

    The line is written only after the batch receipt exists: a crash before
    it reaches the disk just writes that batch again.  A crash inside the
    append leaves a torn last line, which the loader ignores.
    """
    os.write(fd, (json.dumps(entry, sort_keys=True, default=str) + "\n").encode())
    os.fsync(fd)


def _load_checkpoint(fd, identity):
    """Batches an earlier segment committed: ``{event_id: batch_id}`` and receipts.

    ``identity`` holds what every line must share with this run, so a
    checkpoint of another manifest, editions snapshot, parser or batch size
    is refused instead of silently skipped.  A torn last line is not durable
    evidence and is ignored; damage anywhere else cannot be trusted.
    """
    done = {}
    receipts = []
    text = os.pread(fd, os.fstat(fd).st_size, 0).decode("utf-8")
    # Every complete line ends with a newline; a tail without one is torn.
    torn_tail = bool(text) and not text.endswith("\n")
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    for index, raw in enumerate(lines):
        try:
            entry = json.loads(raw)
        except ValueError as exc:
            if index == len(lines) - 1 and torn_tail:
                break
            raise ValueError(f"unusable checkpoint: line {index + 1}") from exc
        if not isinstance(entry, dict) or any(
            entry.get(name) != value for name, value in identity.items()
        ):
            raise ValueError("checkpoint belongs to another replay")
        try:
            event_ids = entry["event_ids"]
            batch_id = entry["receipt"]["batch_id"]
            if (
                not isinstance(event_ids, list)
                or not event_ids
                or any(type(i) is not int or i < 1 for i in event_ids)
                or batch_id != entry["batch_id"]
                or any(i in done for i in event_ids)
            ):
                raise ValueError("malformed checkpoint entry")
        except (ValueError, TypeError, KeyError) as exc:
            raise ValueError(f"unusable checkpoint: line {index + 1}") from exc
        receipts.append(entry["receipt"])
        done.update((event_id, batch_id) for event_id in event_ids)
    return done, receipts


def run(
    manifest,
    editions,
    *,
    store,
    trino=None,
    batch_size=100,
    competition=None,
    code_sha=None,
    require_complete_editions=False,
    state_dir=None,
    resume_state=None,
):
    """Only the injected raw reader and (in write mode) Bronze manager do IO.

    ``resume_state`` is an append-only checkpoint of committed batches: a
    restarted write parses every match again, for one report equal to a
    single full run, but does not write the batches an earlier segment
    committed (#2108).
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if resume_state is not None and trino is None:
        raise ValueError("resume state requires --write")
    manifest_bytes = Path(manifest).read_bytes()
    edition_bytes = Path(editions).read_bytes()
    snapshot = load_editions(Path(editions))
    if snapshot is None:
        raise ValueError("invalid editions snapshot")
    registry = load_denominator()
    target_rows = {
        row.espn_id: row
        for row in registry.rows.values()
        if row.in_target and row.espn_id is not None
    }
    contexts = {}
    for state in snapshot.editions:
        row = registry.row(state.competition_slug)
        if row is not None and row.in_target and row.espn_id is not None:
            key = (row.espn_id, state.year)
            if key in contexts:
                raise ValueError("ambiguous competition/edition")
            contexts[key] = build_competition(row, state)
    grouped = defaultdict(dict)
    rows = list(csv.reader(io.StringIO(manifest_bytes.decode("utf-8"))))
    for fields in rows:
        if len(fields) != 9:
            raise ValueError("manifest must contain nine ledger columns")
        scope, cid, year, event_id, uri, sha, fetched, _, _ = fields
        cid, year, event_id = int(cid), int(year), int(event_id)
        if scope != f"{cid}:{year}" or event_id < 1:
            raise ValueError("invalid manifest scope")
        timestamp = datetime.fromisoformat(fetched.replace("Z", "+00:00"))
        # Trino ledger timestamps are UTC without a timezone suffix.
        timestamp = (
            timestamp.replace(tzinfo=timezone.utc)
            if timestamp.tzinfo is None
            else timestamp.astimezone(timezone.utc)
        )
        versions = grouped[(cid, year, event_id)]
        previous = versions.get(sha)
        candidate = (timestamp, sha, uri)
        if previous is None or candidate > previous:
            versions[sha] = candidate
    missing = sorted(
        {
            (target_rows[cid].slug, year)
            for cid, year, _ in grouped
            if cid in target_rows
            and (competition is None or target_rows[cid].slug == competition)
            and (cid, year) not in contexts
        }
    )
    if trino is not None and require_complete_editions and missing:
        raise ValueError(f"incomplete editions snapshot: {missing}")
    if trino is not None and extract_pyiceberg_writer(trino) is not None:
        ensure_bronze_tables(trino)
    report = {
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "editions_sha256": hashlib.sha256(edition_bytes).hexdigest(),
        "parser_version": PARSER_VERSION,
        "code_sha": _code_sha(code_sha),
        "module_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ledger_rows": len(rows),
        "unique_blobs": len({r[5] for r in rows}),
        "unique_matches": len({key[2] for key in grouped}),
        "mode": "write" if trino is not None else "dry-run",
        "missing_editions": [
            {
                "competition": slug,
                "season_year": year,
                "matches": sum(
                    target_rows[cid].slug == slug and season == year
                    for cid, season, _ in grouped
                    if cid in target_rows
                ),
            }
            for slug, year in missing
        ],
        "matches": [],
        "receipts": [],
    }
    done, prior_receipts, checkpoint = {}, [], None
    if resume_state is not None:
        try:
            checkpoint = _open_checkpoint(resume_state)
            done, prior_receipts = _load_checkpoint(
                checkpoint,
                {
                    "manifest_sha256": report["manifest_sha256"],
                    "editions_sha256": report["editions_sha256"],
                    "parser_version": PARSER_VERSION,
                    "batch_size": batch_size,
                },
            )
            unknown = set(done) - {key[2] for key in grouped}
            if unknown:
                raise ValueError(
                    f"checkpoint names {len(unknown)} events outside the manifest"
                )
            report["resume"] = {
                "state": str(resume_state),
                "prior_receipts": prior_receipts,
            }
        except BaseException:
            if checkpoint is not None:
                os.close(checkpoint)
            raise
    batches = defaultdict(list)

    def flush(key):
        pending = batches[key]
        if not pending:
            return
        # A batch an earlier segment committed is parsed, never written again.
        resumed = [item for item in pending if item[0].schedule.event_id in done]
        pending[:] = [item for item in pending if item[0].schedule.event_id not in done]
        for chosen, record, _, _ in resumed:
            record["outcome"] = "written"
            record["resumed_from"] = done[chosen.schedule.event_id]
        if not pending:
            return
        slug, year = key
        before_by_event = _read_tables(
            trino, slug, year, [p.schedule.event_id for p, _, _, _ in pending]
        )
        ready = []
        for chosen, record, comp, edition in pending:
            try:
                ready.append(
                    (
                        _prepare_write(
                            chosen,
                            comp,
                            edition,
                            store,
                            before=before_by_event.get(chosen.schedule.event_id),
                        ),
                        record,
                    )
                )
            except Exception as exc:
                record.update(
                    outcome="skipped", write_error=f"{type(exc).__name__}: {exc}"
                )
        if not ready:
            pending.clear()
            return
        owners, retake = duplicate_owners(
            trino, slug, year, [p.schedule.event_id for p, _ in ready]
        )
        payloads = [
            replace(p, schedule=replace(p.schedule, duplicate_of=owners[eid]))
            if (eid := p.schedule.event_id) in owners
            else p
            for p, _ in ready
        ]
        receipt = write_tournament_batch(
            TournamentBatch(*key, payloads), trino=trino, state_dir=state_dir
        )
        # Publish the owner before hiding qualifying rows. A retry also repairs
        # an interruption between publication and marking the duplicates.
        for (other_slug, other_year), ids in sorted(retake.items()):
            mark_duplicates(
                trino,
                f"{slug}:{year}",
                other_slug,
                other_year,
                ids,
                state_dir=state_dir,
            )
        report["receipts"].append(asdict(receipt))
        for _, record in ready:
            record["outcome"] = "written"
        if checkpoint is not None:
            # Only a committed batch with its duplicates marked reaches the file.
            _append_checkpoint(
                checkpoint,
                {
                    "manifest_sha256": report["manifest_sha256"],
                    "editions_sha256": report["editions_sha256"],
                    "parser_version": PARSER_VERSION,
                    "batch_size": batch_size,
                    "edition": [slug, year],
                    "code_sha": report["code_sha"],
                    "event_ids": sorted(p.schedule.event_id for p, _ in ready),
                    "batch_id": receipt.batch_id,
                    "receipt": asdict(receipt),
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        pending.clear()

    try:
        for (cid, year, event_id), variants in sorted(grouped.items()):
            context = contexts.get((cid, year))
            slug = target_rows[cid].slug if cid in target_rows else None
            if competition is not None and slug != competition:
                continue
            record = {
                "event_id": event_id,
                "competition_id": cid,
                "season_year": year,
                "competition": slug,
                "variants": len(variants),
                "errors": [],
                "raw_any": dict.fromkeys(PARTS, False),
            }
            report["matches"].append(record)
            if slug is None:
                record["outcome"] = "outside_registry"
                continue
            if context is not None:
                comp, edition = context
            chosen = None
            for fetched, sha, uri in sorted(variants.values(), reverse=True):
                try:
                    body = store.load_exact(uri, sha)
                    try:
                        presence = raw_parts(body)
                        for part in PARTS:
                            record["raw_any"][part] |= presence[part]
                    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
                        presence = dict.fromkeys(PARTS, False)
                    if context is None:
                        continue
                    event = schedule_row_from_header(
                        body, competition=comp, edition=edition
                    )
                    if event.event_id != event_id:
                        raise ValueError("manifest event identity mismatch")
                    parsed = parse_summary(
                        body, competition=comp, edition=edition, event=event
                    )
                    if parsed.disposition is SummaryDisposition.SOURCE_MALFORMED:
                        record["errors"].append(
                            {
                                "sha256": sha,
                                "reason": parsed.reason,
                                "disposition": parsed.disposition.value,
                            }
                        )
                        continue
                    if chosen is None:
                        chosen = MatchPayload(event, parsed, RawRef(uri, sha, fetched))
                        record.update(
                            selected_sha256=sha,
                            raw=presence,
                            parsed=parsed_parts(parsed),
                            anomalies=list(parsed.anomalies),
                            disposition=parsed.disposition.value,
                        )
                except (RawStoreError, OSError, EspnParseError, ValueError) as exc:
                    record["errors"].append({"sha256": sha, "reason": str(exc)})
            record["other_variants"] = len(variants) - (chosen is not None)
            if context is None:
                record["outcome"] = "missing_edition"
            elif chosen is None:
                record["outcome"] = "no_valid_summary"
            elif trino is None:
                record["outcome"] = "parsed"
            else:
                key = (slug, year)
                batches[key].append((chosen, record, comp, edition))
                if len(batches[key]) >= batch_size:
                    flush(key)
        for key in sorted(batches):
            flush(key)
    finally:
        if checkpoint is not None:
            os.close(checkpoint)
    report["corpus"] = _aggregate(report["matches"])
    report["competitions"] = {
        slug: _aggregate([r for r in report["matches"] if r["competition"] == slug])
        for slug in sorted(
            {r["competition"] for r in report["matches"] if r["competition"]}
        )
    }
    if resume_state is not None:
        resumed = [r["resumed_from"] for r in report["matches"] if "resumed_from" in r]
        report["resume"].update(
            resumed_events=len(resumed),
            # Batches this run skipped: a --competition selection leaves the
            # rest of the checkpoint in report["resume"]["prior_receipts"].
            resumed_batches=len(set(resumed)),
        )
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--editions", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--write", action="store_true")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--competition")
    parser.add_argument(
        "--require-complete-editions", action="store_true",
        help="reject writes if selected manifest seasons are absent from editions",
    )
    from .gate import default_state_path

    parser.add_argument("--state-dir", type=Path, default=default_state_path().parent)
    parser.add_argument(
        "--resume-state", type=Path,
        help="append-only checkpoint of committed batches; a restarted --write "
             "skips the batches recorded there",
    )
    parser.add_argument("--report", type=Path)
    parser.add_argument("--code-sha", help="release commit in containers without .git")
    args = parser.parse_args(argv)
    trino = None
    try:
        if args.write:
            from .trino_manager import EspnIcebergWriter

            trino = EspnIcebergWriter()
        report = run(
            args.manifest,
            args.editions,
            store=EspnRawStore.from_env(),
            trino=trino,
            batch_size=args.batch_size,
            competition=args.competition,
            code_sha=args.code_sha,
            require_complete_editions=args.require_complete_editions,
            state_dir=args.state_dir,
            resume_state=args.resume_state,
        )
    finally:
        closer = getattr(trino, "close", None)
        if callable(closer):
            active_exc = sys.exc_info()[0] is not None
            try:
                closer()
            except Exception:
                if not active_exc:
                    raise
    output = json.dumps(report, ensure_ascii=False, sort_keys=True, default=str)
    if args.report:
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        temp_report = report_path.with_name(
            f"{report_path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
        )
        try:
            with temp_report.open("w", encoding="utf-8") as handle:
                handle.write(output + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_report, report_path)
        except BaseException:
            temp_report.unlink(missing_ok=True)
            raise
    print(output)


if __name__ == "__main__":
    main()
