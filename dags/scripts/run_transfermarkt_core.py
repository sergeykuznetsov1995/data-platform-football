"""Run a Transfermarkt scope. Offline mode reads a recorded manifest.

An optional --section-plan JSON file supplies the section fields of CoreScopePlan.
For example, {"club_value_targets": [{"competition_id": "VIE1", "slug": "v-league-1"}]}
selects club values. The other non-match sections accept an explicit source URL
in {"section_targets": [{"endpoint": "club_staff", "url":
"https://www.transfermarkt.com/sc-paderborn-07/mitarbeiter/verein/127"}]}.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import sys
from urllib.parse import urlsplit
import uuid

MAX_FIXTURE_JSON_BYTES = 32 * 1024 * 1024
MAX_FIXTURE_BLOB_BYTES = 64 * 1024 * 1024
MAX_FIXTURE_DECOMPRESSED_BYTES = 128 * 1024 * 1024


if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    offline = modes.add_parser("offline", help="Replay a fixture manifest")
    offline.add_argument("--fixtures-root", type=Path, required=True)
    offline.add_argument("--require-complete", action="store_true",
                         help="Require a conclusive result for each outcome and a physical receipt for each write")
    live = modes.add_parser("live", help="Fetch using the configured transport")
    live.add_argument("--club", action="append", default=[], metavar="ID:SLUG[:NAME]")
    live.add_argument("--player", action="append", default=[], metavar="ID")
    live.add_argument("--coach", action="append", default=[], metavar="ID:SLUG")
    live.add_argument("--i-have-transport-permission", action="store_true")
    for mode in (offline, live):
        mode.add_argument("--section-plan", type=Path, metavar="JSON",
                          help="CoreScopePlan section targets, including the competition context for rumours")
        for field in ("league", "season"):
            mode.add_argument(f"--{field}", required=True)
        for field in ("scope-id", "cycle-id"):
            mode.add_argument(f"--{field}", required=mode is live)
        mode.add_argument("--edition-id")
        mode.add_argument("--report-out", type=Path)
        mode.add_argument("--write", action="store_true")
        mode.add_argument("--trino-host")
        mode.add_argument("--trino-port", type=int)
        mode.add_argument("--trino-user")
    return parser


def _safe_fixture_child(root_resolved: Path, candidate: Path) -> Path:
    resolved = candidate.resolve()
    if not resolved.is_relative_to(root_resolved):
        raise ValueError(f"Fixture path escapes root: {candidate}")
    return candidate


def _read_bounded_bytes(path: Path, max_bytes: int) -> bytes:
    size = path.stat().st_size
    if size > max_bytes:
        raise ValueError(f"Fixture file exceeds {max_bytes} bytes: {path}")
    data = path.read_bytes()
    if len(data) > max_bytes:
        raise ValueError(f"Fixture file exceeds {max_bytes} bytes: {path}")
    return data


def _decompress_bounded(compressed: bytes, max_bytes: int = MAX_FIXTURE_DECOMPRESSED_BYTES) -> bytes:
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream:
        body = stream.read(max_bytes + 1)
    if len(body) > max_bytes:
        raise ValueError(f"Decompressed fixture exceeds {max_bytes} bytes")
    return body


def _load_records(root):
    root_resolved = root.resolve()
    manifest_path = _safe_fixture_child(root_resolved, root / "manifest.json")
    manifest = json.loads(_read_bounded_bytes(manifest_path, MAX_FIXTURE_JSON_BYTES).decode("utf-8"))
    records = {}
    hashes_by_capture = {}
    for fixture in manifest["fixtures"]:
        capture_id = fixture["capture_id"]
        endpoint = str(fixture["endpoint"])
        if "/" in endpoint or "\\" in endpoint or endpoint in {"", ".", ".."}:
            raise ValueError(f"Invalid fixture endpoint segment: {endpoint!r}")
        if "/" in str(capture_id) or "\\" in str(capture_id) or str(capture_id) in {"", ".", ".."}:
            raise ValueError(f"Invalid fixture capture_id segment: {capture_id!r}")
        path = _safe_fixture_child(root_resolved, root / "captures" / endpoint / f"{capture_id}.json")
        record = json.loads(_read_bounded_bytes(path, MAX_FIXTURE_JSON_BYTES).decode("utf-8"))
        if record["capture_id"] != capture_id:
            raise ValueError(f"Capture ID mismatch in {path}")
        if record["endpoint"] != fixture["endpoint"]:
            raise ValueError(f"Fixture endpoint mismatch in {path}")
        body_hash = record["content_hash"]
        if hashes_by_capture.setdefault(capture_id, body_hash) != body_hash:
            raise ValueError("capture_evidence_conflict")
        blob_rel = str(fixture["blob_file"])
        if Path(blob_rel).is_absolute():
            raise ValueError(f"Fixture path escapes root: {blob_rel}")
        blob = _safe_fixture_child(root_resolved, root / blob_rel)
        url = record["url"]
        if url in records:
            raise ValueError(f"Multiple fixture captures for {url}")
        records[url] = (record, blob)
    return records


def _fixture_fetch(records):
    from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
    from scrapers.transfermarkt.sections import parse_json_integer

    requested = set()
    reached = set()

    def fetch(url, *, as_json, label, context=None, validator=None):
        requested.add(url)
        entry = records.get(url)
        if entry is None:
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error="fixture_missing")
        record, blob = entry
        if record["endpoint"] != label:
            raise ValueError(f"{label} raw capture endpoint differs")
        reached.add(url)
        status = record["status_code"]
        if status != 200 and not (label == "club_stadium" and status == 404):
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error=f"http_{status}", status_code=status)
        evidence = {
            "raw_capture_id": record["capture_id"], "raw_body_hash": record["content_hash"],
            "raw_fetched_at": record["fetched_at"], "status_code": status,
        }
        if status == 404:
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, error="http_404", **evidence)
        body = _decompress_bounded(_read_bounded_bytes(blob, MAX_FIXTURE_BLOB_BYTES))
        if hashlib.sha256(body).hexdigest() != record["content_hash"]:
            raise ValueError("body_hash_mismatch")
        text = body.decode("utf-8")
        if as_json:
            try:
                value = json.loads(text, parse_int=parse_json_integer)
            except ValueError:
                return FetchOutcome(
                    status=FetchStatus.SCHEMA_ERROR, error="invalid_json", **evidence,
                )
        else:
            value = text
        return FetchOutcome(status=FetchStatus.OK, value=value, **evidence)

    fetch.requested = requested
    fetch.reached = reached
    return fetch


def _fixture_raw_loader(records):
    def load(capture_id, url):
        record, blob = records[url]
        if record["capture_id"] != capture_id:
            raise ValueError(f"Capture ID mismatch for {url}")
        return _decompress_bounded(_read_bounded_bytes(blob, MAX_FIXTURE_BLOB_BYTES)), _RawRecord(record)

    return load


class _RawRecord:
    def __init__(self, record):
        self.capture_id = record["capture_id"]
        self.scope_id = record.get("scope_id")
        self.cycle_id = record.get("cycle_id")
        self.status_code = record["status_code"]
        self.endpoint = record["endpoint"]
        self.content_hash = record["content_hash"]
        self.url = record["url"]
        self.fetched_at = record["fetched_at"]


def _report(report, plan, path, completion=None):
    if path:
        summary = {**asdict(report), "plan": asdict(plan)}
        if completion is not None:
            summary["completion"] = completion
        payload = json.dumps(summary, indent=2, ensure_ascii=False) + "\n"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.parent / f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
        try:
            tmp.write_text(payload, encoding="utf-8")
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    else:
        print("entity\tstatus\trows")
        for item in report.outcomes:
            print(item["entity"], item["status"], item["rows"], sep="\t")
        print(f"DQ passed: {report.dq['passed']}")


def completion_error(report, connection_factory) -> str | None:
    """Check every outcome and, for a write, bind it to the writer's physical proof."""
    from scrapers.transfermarkt import core, native_writer

    if report.dq["passed"] is not True or not report.outcomes:
        return "data-quality checks failed or the plan returned no outcomes"
    for outcome in report.outcomes:
        if (outcome["scope_id"], outcome["cycle_id"]) != (report.scope_id, report.cycle_id):
            return "outcome scope or cycle differs from the plan"
        if outcome["status"] not in core.CONCLUSIVE_CORE_STATUSES or not outcome["source_capture_id"]:
            return f"{outcome['entity']}: {outcome['status']} ({outcome['status_reason']})"
    if connection_factory is None:
        return None

    # CoreRun makes one native plan per conclusive outcome in the same order.
    # The writer returns its proofs and their original plan hashes in that order.
    outcomes = iter(report.outcomes)
    expected = Counter()
    bundle_digests = defaultdict(set)
    digest_by_receipt_id = {}
    for receipt in report.receipts:
        diagnostics = core._receipt_diagnostics(receipt)
        if diagnostics:
            return "invalid writer receipt: " + ", ".join(diagnostics)
        run = receipt["run_id"]
        members = receipt.get("plans", ())
        if not members:
            return "writer bundle has no member proofs"
        digest = receipt["plan_sha256"]
        hashes = [None] * len(members)
        identity = receipt.get("identity")
        if identity is not None:
            # An alias keeps the digest and member hashes used by the warehouse.
            if not isinstance(identity, dict):
                return "invalid writer bundle identity"
            digest, hashes = identity.get("digest"), identity.get("plan_hashes")
            if (not isinstance(digest, str) or not digest or not isinstance(hashes, (list, tuple))
                    or len(hashes) != len(members) or not all(isinstance(h, str) and h for h in hashes)):
                return "invalid writer bundle identity"
        if digest in bundle_digests[run]:
            return "duplicate writer bundle"
        bundle_digests[run].add(digest)
        for proof, plan_hash in zip(members, hashes, strict=True):
            if not proof.get("physical_hash") or proof["expected_rows"] != proof["rows"]:
                return "writer member has no matching physical readback"
            outcome = next(outcomes, None)
            if outcome is None or (run, proof["entity"], proof["table"], proof["rows"]) != (
                    outcome["run_id"], outcome["entity"], core.CORE_TABLES.get(outcome["entity"]), outcome["rows"]):
                return "writer member differs from its planned outcome"
            member_id = None
            if plan_hash is not None:
                member_id = native_writer._receipt_id(plan_hash, run, digest)
                if member_id in digest_by_receipt_id:
                    return "duplicate writer member"
                digest_by_receipt_id[member_id] = digest
            expected[(member_id, plan_hash, run, digest, receipt["committed_batch"], outcome["entity"],
                      "iceberg.bronze." + proof["table"], outcome["source_capture_id"], outcome["status"],
                      outcome["status_reason"], outcome["rows"], proof["physical_hash"])] += 1
    if next(outcomes, None) is not None:
        return "number of writer member proofs differs from the number of outcomes"

    run_ids = list(bundle_digests)
    stored = Counter()
    receipt_ids = set()
    with closing(connection_factory()) as connection, closing(connection.cursor()) as cursor:
        for start in range(0, len(run_ids), 100):
            group = run_ids[start:start + 100]
            placeholders = ", ".join("?" for _ in group)
            rows = native_writer._query_rows(cursor, f"""
                SELECT receipt_id, plan_sha256, run_id, entity, source_capture_id, observation_status, status_reason,
                       expected_rows, row_count, committed_batch, target_table, physical_hash
                FROM {native_writer.CORE_RECEIPTS_TABLE}
                WHERE scope_id = ? AND cycle_id = ? AND run_id IN ({placeholders})
            """, (report.scope_id, report.cycle_id, *group))
            for receipt_id, plan_hash, run, entity, capture, status, reason, planned, actual, batch, table, physical in rows:
                digest = digest_by_receipt_id.get(receipt_id)
                member_id, member_hash = receipt_id, plan_hash
                if digest is None:
                    # Older packets have no ordered plan hashes. Their digest still binds each receipt ID.
                    digest = next((d for d in bundle_digests[run]
                                   if native_writer._receipt_id(plan_hash, run, d) == receipt_id), None)
                    if digest is None:
                        continue  # Unrelated packet sharing the pinned run time.
                    member_id, member_hash = None, None
                if receipt_id in receipt_ids:
                    return "duplicate warehouse receipt"
                receipt_ids.add(receipt_id)
                if planned != actual:
                    return "stored receipt row count differs from its plan"
                stored[(member_id, member_hash, run, digest, batch, entity, table,
                        capture, status, reason, actual, physical)] += 1
    if stored != expected:
        return "stored receipts differ from the outcomes or their physical readbacks"
    return None


def _season_year(season):
    """The saison year of a slug, with the century window of season.py."""
    from scrapers.transfermarkt import core

    return core.saison_year(season)


def _squad_season_matches(url, season):
    """A squad fixture belongs to the run only when its saison year matches."""
    parts = urlsplit(url).path.strip("/").split("/")
    if len(parts) < 6 or parts[1] != "kader" or parts[4] != "saison_id" or not parts[5].isdecimal():
        raise ValueError(f"Unrecognised squad fixture URL {url!r}")
    return int(parts[5]) == _season_year(season)


def _fixture_in_scope(endpoint, url, league, season):
    if endpoint == 'squad':
        return _squad_season_matches(url, season)
    if endpoint == 'current_injury':
        # Raw archives contain injury lists of many competitions. The page
        # itself must also prove the requested edition before it can write.
        from scrapers.transfermarkt import section_catalog

        scope = section_catalog.source_scope(endpoint, url, edition_id=str(_season_year(season)))
        return scope['competition_id'] == league
    return True


def _club_parts(value):
    parts = value.split(":", 2)
    if len(parts) < 2 or not all(parts[:2]):
        raise ValueError(f"Expected club ID:SLUG[:NAME], got {value!r}")
    return parts[0], parts[1], parts[2] if len(parts) == 3 else ""


def _coach_parts(value):
    parts = value.split(":")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"Expected coach ID:SLUG, got {value!r}")
    return tuple(parts)


_SECTION_FIELDS = {
    'attendance': 'attendance_editions', 'club_values': 'club_value_targets',
    'coach_achievement': 'achievement_holders', 'player_achievement': 'achievement_holders',
    'club_achievement': 'achievement_holders', 'rumours': 'rumour_competitions',
    'referee_directory': 'referee_directories', 'referee_profile': 'referee_profile_ids',
    'representation': 'representation_player_ids',
}


def _section_options(path):
    if path is None:
        return {}
    document = json.loads(path.read_text(encoding='utf-8'))
    return section_options(document)


def section_options(document):
    from scrapers.transfermarkt import orchestrator as runner

    models = {
        'attendance_editions': runner.AttendanceEditionTarget, 'club_value_targets': runner.ClubValueTarget,
        'achievement_holders': runner.AchievementHolderTarget, 'rumour_competitions': runner.RumourCompetitionTarget,
        'referee_directories': runner.RefereeDirectoryTarget, 'section_targets': runner.SectionTarget,
    }
    fields = set(_SECTION_FIELDS.values()) | {'section_targets'}
    if not isinstance(document, dict) or not document or document.keys() - fields:
        raise ValueError('section plan contains unknown fields or is empty')
    options = {}
    for field, items in document.items():
        if not isinstance(items, list) or not items:
            raise ValueError(f'{field} must contain at least one target')
        if field in models:
            if not all(isinstance(item, dict) for item in items):
                raise ValueError(f'{field} must contain target objects')
            try:
                options[field] = tuple(models[field](**item) for item in items)
            except TypeError as exc:
                raise ValueError(f'invalid {field} target: {exc}') from exc
        else:
            if not all(isinstance(item, str) for item in items):
                raise ValueError(f'{field} must contain string IDs')
            options[field] = tuple(items)
    return options


def _live_plan(args):
    return build_scope_plan(
        league=args.league, season=args.season, scope_id=args.scope_id, cycle_id=args.cycle_id,
        edition_id=args.edition_id, clubs=args.club, players=args.player, coaches=args.coach,
        options=_section_options(getattr(args, 'section_plan', None)),
    )


def build_scope_plan(*, league, season, scope_id, cycle_id, edition_id=None,
                     clubs=(), players=(), coaches=(), options=None):
    from scrapers.transfermarkt.orchestrator import (
        ClubTarget, CoreScopePlan, coach_history_url, squad_url,
    )

    year = _season_year(season)
    if not (clubs or players or coaches or options):
        raise ValueError('supply a club, player, coach or section plan')
    club_targets = tuple(
        ClubTarget(club_id, slug, name, squad_url(slug, club_id, year),
                   coach_history_url(slug, club_id))
        for club_id, slug, name in map(_club_parts, clubs)
    )
    return CoreScopePlan(
        league=league, season=season, scope_id=scope_id, cycle_id=cycle_id,
        edition_id=edition_id or str(year), edition_inferred=edition_id is None, clubs=club_targets,
        market_value_player_ids=tuple(players),
        transfer_player_ids=tuple(players),
        coach_profile_ids=tuple(map(_coach_parts, coaches)),
        **(options or {}),
    )


# Endpoints of the stage-B core lanes. Their records of another season are on
# file by design (the sample mixes seasons): a run owns exactly one of them.
_CORE_ENDPOINTS = frozenset({"squad", "coach_history", "market_value_points", "transfer_events", "coach_profile"})


def _offline_attendance_targets(urls):
    from scrapers.transfermarkt import attendance, core, sections
    from scrapers.transfermarkt.orchestrator import AttendanceEditionTarget

    starts = {}
    for url in urls:
        parts = urlsplit(url)
        match = attendance._ATTENDANCE_PATH_RE.fullmatch(parts.path)
        if match is None or not sections._attendance_source_valid(url):
            raise ValueError(f"Fixture endpoint 'attendance' does not match its URL {url!r}")
        competition, edition = match.groups()
        attendance._validate_attendance_url(
            url, host=core.TRANSFERMARKT_HOST, path=parts.path,
            competition=competition, edition=edition)
        key = (competition, edition)
        starts.setdefault(key, None)
        if sections._attendance_page_number(url) == 1:
            if starts[key] is not None:
                raise ValueError("attendance_duplicate_first_page")
            starts[key] = AttendanceEditionTarget(
                competition, int(edition), parts.path.split("/")[1], start_url=url)
    if None in starts.values():
        raise ValueError("attendance_first_page_missing")
    return tuple(starts.values())


def _offline_plan(args, records):
    from scrapers.transfermarkt import core, section_catalog
    from scrapers.transfermarkt.orchestrator import ClubTarget, CoreScopePlan, SectionTarget

    if not records:
        raise ValueError("The fixture manifest contains no captures")
    first = next(iter(records.values()))[0]
    season = args.season
    options = _section_options(getattr(args, 'section_plan', None))
    section_starts = {}
    clubs = {}
    mv_players = []
    transfer_players = []
    coaches = {}
    attendance_urls = []
    squad_year = None
    for url, (record, _blob) in records.items():
        endpoint = record["endpoint"]
        if endpoint in section_catalog.ENTITIES:
            if not _fixture_in_scope(endpoint, url, args.league, season):
                continue
            if 'section_targets' not in options:
                edition = str(args.edition_id or record.get('edition_id') or _season_year(season))
                values = section_catalog.source_scope(endpoint, url, edition_id=edition, competition_id=args.league)
                key = (endpoint, tuple(sorted(values.items())))
                section_starts.setdefault(key, None)
                module = section_catalog.BY_ENDPOINT[endpoint]
                if endpoint not in module.PAGINATED or module.page_number(endpoint, url) == 1:
                    if section_starts[key] is not None:
                        raise ValueError(f'{endpoint}:duplicate_first_page')
                    section_starts[key] = SectionTarget(endpoint, url)
            continue
        if _SECTION_FIELDS.get(endpoint) in options:
            continue
        if endpoint == "attendance":
            attendance_urls.append(url)
            continue
        if endpoint not in _CORE_ENDPOINTS:
            if endpoint in core._ENDPOINTS:
                raise ValueError(f"The offline replay plan cannot represent {endpoint!r} fixtures yet")
            continue
        parts = urlsplit(url).path.strip("/").split("/")
        match endpoint, parts:
            case "squad", [slug, "kader", "verein", club_id, "saison_id", year, "plus", "1"]:
                # The sample mixes seasons; a run owns exactly one of them.
                if _squad_season_matches(url, season):
                    squad_year = int(year)
                    club = clubs.setdefault(club_id, {"club_slug": slug})
                    if "squad_url" in club:
                        raise ValueError(f"Conflicting squad fixture URLs for club {club_id}: "
                                         f"{club['squad_url']}, {url}")
                    club["squad_url"] = url
            case "coach_history", [slug, "mitarbeiterhistorie", "verein", club_id, "plus", "1"]:
                clubs.setdefault(club_id, {"club_slug": slug})["coach_history_url"] = url
            case "market_value_points", ["ceapi", "marketValueDevelopment", "graph", player_id]:
                mv_players.append(player_id)
            case "transfer_events", ["ceapi", "transferHistory", "list", player_id]:
                transfer_players.append(player_id)
            case "coach_profile", [slug, "profil", "trainer", coach_id]:
                coaches[coach_id] = slug
            case _:
                raise ValueError(f"Fixture endpoint {endpoint!r} does not match its URL {url!r}")

    edition = args.edition_id or squad_year or first.get("edition_id") or _season_year(season)
    if any(target is None for target in section_starts.values()):
        raise ValueError('section_first_page_missing')
    if section_starts:
        options['section_targets'] = tuple(section_starts.values())
    if attendance_urls:
        options['attendance_editions'] = _offline_attendance_targets(attendance_urls)
    return CoreScopePlan(
        league=args.league, season=season,
        scope_id=args.scope_id or first["scope_id"], cycle_id=args.cycle_id or first["cycle_id"],
        edition_id=str(edition), edition_inferred=args.edition_id is None,
        clubs=tuple(ClubTarget(club_id=key, **value) for key, value in clubs.items()),
        market_value_player_ids=tuple(sorted(set(mv_players))),
        transfer_player_ids=tuple(sorted(set(transfer_players))),
        coach_profile_ids=tuple(sorted(coaches.items())),
        **options,
    )


def _write_options(args):
    from inspect import signature
    import os

    from trino.auth import BasicAuthentication
    from trino.dbapi import Connection, connect

    from scrapers.transfermarkt.native_writer import CommittingConnection
    from scrapers.transfermarkt.writer import TransfermarktIcebergWriter

    host = args.trino_host or os.getenv("TRINO_HOST", "trino")
    port = args.trino_port or int(os.getenv("TRINO_PORT", "8080"))
    user = args.trino_user or os.getenv("TRINO_USER", "airflow")
    password = os.getenv("TRINO_PASSWORD")
    transport = {"max_attempts": 1}
    if "legacy_prepared_statements" in signature(Connection).parameters:
        transport["legacy_prepared_statements"] = False

    def connection_factory():
        kwargs = {
            "host": host,
            "port": port,
            "user": user,
            "catalog": "iceberg",
            "schema": "bronze",
            "http_scheme": "https" if password else "http",
            "auth": BasicAuthentication(user, password) if password else None,
            "request_timeout": 300.0,
            "session_properties": {"enable_dynamic_filtering": "false"},
            **transport,
        }
        if password:
            kwargs["verify"] = False
        connection = connect(**kwargs)
        return CommittingConnection(connection)

    return {"connection_factory": connection_factory,
            "writer": TransfermarktIcebergWriter(trino_host=host, trino_port=port, trino_user=user)}


def _build_live_client(args):
    from scrapers.transfermarkt.client import (
        PROVIDER_GRANT_ENV_VAR,
        ProxyFilterLeaseProvider,
        SharedTrafficLedger,
        TransfermarktHttpClient,
    )
    from scrapers.transfermarkt.models import (
        SCOPE_HARD_PROVIDER_BYTE_CAP,
        SCOPE_RETRY_LIMIT,
        SCOPE_SOFT_PROVIDER_BYTE_STOP,
    )

    control_url = os.getenv("TM_PROXY_CONTROL_URL", "").strip()
    kwargs = {}
    if control_url:
        dag_id = os.getenv("TM_DAG_ID", "").strip() or "dag_ingest_transfermarkt"
        task_id = os.getenv("AIRFLOW_CTX_TASK_ID", "").strip() or "run_transfermarkt_core"
        kwargs["lease_provider"] = ProxyFilterLeaseProvider(control_url)
        kwargs["lease_metadata"] = {
            "dag_id": dag_id,
            "run_id": args.cycle_id,
            "task_id": task_id,
            "scope": args.scope_id,
        }
        if not os.getenv(PROVIDER_GRANT_ENV_VAR, "").strip():
            kwargs["traffic_ledger"] = SharedTrafficLedger(
                hard_provider_bytes=SCOPE_HARD_PROVIDER_BYTE_CAP,
                soft_provider_bytes=SCOPE_SOFT_PROVIDER_BYTE_STOP,
                retry_limit=SCOPE_RETRY_LIMIT,
            )
    return TransfermarktHttpClient(**kwargs)


def main(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    if args.mode == "live":
        print("Paid Transfermarkt traffic requires the owner's transport permission.", file=sys.stderr)
        if not args.i_have_transport_permission:
            parser.error("live mode requires --i-have-transport-permission")

    from scrapers.transfermarkt.orchestrator import CoreRun, CoreRunError, planned_urls

    client = None
    try:
        if args.edition_id == "":
            raise ValueError("season_edition_mismatch")
        records = _load_records(args.fixtures_root) if args.mode == "offline" else None
        plan = _offline_plan(args, records) if records is not None else _live_plan(args)
        urls = planned_urls(plan)
        if records is not None:
            missing = [url for url in urls if url not in records]
            if missing:
                raise ValueError("Missing planned fixture: " + ", ".join(missing))
            fetch = _fixture_fetch(records)
            run = CoreRun(fetch, request_raw_loader=_fixture_raw_loader(records))
        else:
            client = _build_live_client(args)
            raw_loader = getattr(client, "_raw_store", None)
            raw_loader = raw_loader.load_capture if raw_loader is not None else None
            run = CoreRun(client.fetch, raw_loader=raw_loader)
        write_args = _write_options(args) if args.write else {}
        report = run.run(plan, **write_args)
        incomplete_fixtures = False
        if args.mode == "offline":
            # A record of a section the core replay plans for that the run
            # never reached is a plan that skipped it in silence: nothing may
            # report success over it. Records of other seasons and of donors
            # the replay does not plan for are on file by design.
            from scrapers.transfermarkt import core

            eligible = {
                url for url, (record, _) in records.items()
                if record["endpoint"] in core._ENDPOINTS
                and _fixture_in_scope(record["endpoint"], url, plan.league, plan.season)
            }
            missing = fetch.requested - fetch.reached
            unreached = eligible - fetch.requested
            if missing:
                print("Missing fixture responses:", *sorted(missing), sep="\n", file=sys.stderr)
            if unreached:
                print("Unreached fixture records:", *sorted(unreached), sep="\n", file=sys.stderr)
            incomplete_fixtures = bool(missing or unreached)
        completion = None
        if args.mode == "offline" and args.require_complete:
            error = ("incomplete fixture replay" if incomplete_fixtures
                     else completion_error(report, write_args.get("connection_factory")))
            completion = {"passed": error is None, "error": error}
        _report(report, plan, args.report_out, completion)
        if incomplete_fixtures:
            return 2
        if completion is not None and not completion["passed"]:
            print("Incomplete run:", completion["error"], file=sys.stderr)
            return 1
    except (ValueError, KeyError, OSError, CoreRunError, RuntimeError) as exc:
        parser.exit(2, f"{parser.prog}: {exc}\n")
    finally:
        if client is not None:
            client.close()
    verified = bool(report.receipts) and all(r.get("verified") is True for r in report.receipts)
    return 0 if report.dq["passed"] is True and (not args.write or verified) else 1


if __name__ == "__main__":
    sys.exit(main())
