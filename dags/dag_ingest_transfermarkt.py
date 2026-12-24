"""Bounded production ingest for Transfermarkt native v2.

The promoted registry is the only source of crawl scopes.  One mapped child
owns one exact ``competition x edition`` cycle; mapped children are serialized
through the paid-proxy pool and share one provider-byte ledger.  The downstream
Silver build is triggered only after every immutable child manifest is green.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
import json
import logging
from functools import wraps
import time
import os
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from utils.alerts import telegram_on_failure
from utils.config import CURRENT_SEASON, DAG_TAGS, SCHEDULES
from utils.default_args import SCRAPER_ARGS
from utils.transfermarkt_bash_operator import TransfermarktBashOperator

# The budget canon (scrapers/transfermarkt/models.py) is stdlib-only and is
# the single source for every paid-traffic number the DAG pins.
from scrapers.transfermarkt.models import (
    DEFAULT_ENTITY_TIMEOUT_SECONDS,
    MAX_ROSTER_WINDOW,
    MAX_SCOPE_BATCH,
    PARENT_REQUEST_LIMIT,
    PARENT_RETRY_LIMIT,
    SCOPE_HARD_PROVIDER_BYTE_CAP,
    SCOPE_REQUEST_LIMIT,
    SCOPE_RETRY_LIMIT,
    SCOPE_SOFT_PROVIDER_BYTE_STOP,
    SCOPE_WALL_CLOCK_TIMEOUT_SECONDS,
)


logger = logging.getLogger(__name__)

MV_HISTORY_DAILY_LIMIT = MAX_ROSTER_WINDOW
COACH_HISTORY_TTL_DAYS = 28
CHECKPOINT_TTL_DAYS = 35
PENDING_CHECKPOINT_DIR = '/opt/airflow/logs/transfermarkt-checkpoints'
APPROVAL_JOURNAL = '/opt/airflow/logs/transfermarkt-approvals/journal.json'
# Per-scope caps (one exact competition x edition child cycle).
PROVIDER_HARD_CAP_BYTES = SCOPE_HARD_PROVIDER_BYTE_CAP
PROVIDER_SOFT_STOP_BYTES = SCOPE_SOFT_PROVIDER_BYTE_STOP
PROXY_REQUEST_LIMIT = SCOPE_REQUEST_LIMIT
PROXY_RETRY_LIMIT = SCOPE_RETRY_LIMIT
PROXY_CONCURRENCY = 1
# Only an edition the promoted registry still marks current has to have been
# captured recently; a finished edition's manifest never expires, or a slot that
# takes months to assemble would evict its own history faster than a bounded
# daily crawl could re-earn it.
SCOPE_SET_COVERAGE_MAX_AGE_DAYS = 7
# A partial slot names the scopes it still owes without dragging the whole
# ~9.7k-scope target through XCom.
MAX_REPORTED_SCOPE_IDS = 100
STANDING_POLICY_PATH = (
    '/opt/airflow/dags/configs/transfermarkt/standing_approval_policy.json'
)
STANDING_POLICY_ENV_GATE = 'TM_STANDING_POLICY_ENABLED'
CURRENT_QUALIFICATION_PATH = (
    Path(__file__).resolve().parent / 'configs/transfermarkt/current_signal_qualification.json'
)
CURRENT_STATE_ROOT = Path('/opt/airflow/logs/transfermarkt-native-v2/current')


def _current_qualification() -> dict[str, Any] | None:
    """Enable the signal lane only with the measured, immutable qualification.

    Missing evidence leaves the existing daily lane in place. Invalid evidence
    is a configuration failure, never permission to weaken the detector.
    """
    if not CURRENT_QUALIFICATION_PATH.exists():
        return None
    from dags.scripts.run_transfermarkt_current import validate_qualification
    from scrapers.transfermarkt.signal_qualification import load_qualification_wrapper

    return validate_qualification(load_qualification_wrapper(CURRENT_QUALIFICATION_PATH))


def _current_schedule():
    if _current_qualification() is None:
        return SCHEDULES.get('dag_ingest_transfermarkt', '0 4 * * *')
    from dags.utils.transfermarkt_current_timetable import TransfermarktCurrentTimetable

    if TransfermarktCurrentTimetable is None:
        raise RuntimeError('real Airflow timetable support is required for TM current')
    return TransfermarktCurrentTimetable(reserve_discovery=True)


def _plan_current_portion(
    context, registry_rows, preflight, qualification, *, collect_club_values=False,
):
    from dags.utils.transfermarkt_current_timetable import work_deadline

    started = context['dag_run'].start_date
    if started.tzinfo is None:
        from datetime import timezone
        started = started.replace(tzinfo=timezone.utc)
    cycle = str(context['run_id'])
    import hashlib

    key = hashlib.sha256(cycle.encode()).hexdigest()
    job = CURRENT_STATE_ROOT / 'jobs' / f'{key}.json'
    report = CURRENT_STATE_ROOT / 'reports' / f'{key}.json'
    from dags.scripts.run_transfermarkt_current import _atomic

    _atomic(job, {
        # Historical rows are unnecessary for this lane and would duplicate
        # the entire registry in every short portion's durable job.
        'registry_rows': [row for row in registry_rows if row.get('is_current') is True],
        'preflight': preflight,
        'cycle_id': cycle, 'qualification': qualification,
        'deadline_at': work_deadline(started, reserve_discovery=True).isoformat(),
    })
    return [{
        'PYTHONPATH': '/opt/airflow:/opt/airflow/dags',
        'PATH': '/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin',
        'TM_DAG_ID': 'dag_ingest_transfermarkt', 'TM_RUN_ID': cycle,
        'TM_WRITE_MODE': str(preflight['write_mode']),
        'TM_STANDING_POLICY_PATH': STANDING_POLICY_PATH,
        'TM_CURRENT_JOB': str(job), 'TM_CURRENT_REPORT': str(report),
        'TM_CLUB_VALUES_ENABLED': 'true' if collect_club_values else 'false',
    }]


def _child_operator_kwargs(environment):
    """Bound current work without cancelling the retained one-shot path."""
    return {
        'env': environment,
        'execution_timeout': timedelta(
            minutes=45,
        ) if environment.get('TM_CURRENT_JOB') else timedelta(
            seconds=SCOPE_WALL_CLOCK_TIMEOUT_SECONDS,
        ),
    }
# #1389: one paid page through the same gateway lease path as the children
# before any scope is planned.  A dead pool answers the CONNECT with a pseudo
# status or a short error page; a real competition start page is well over
# 60 KiB, so a 200 with a small body is an error page, not the source.  One
# blocked exit (403/405/429), one gateway 5xx or one transport failure is
# not a dead pool: the client closes the lease and asks the gateway for
# another exit, at most three leases per probe (a 200 challenge page: two,
# the client's own cap).  A dead pool therefore costs three short leases.
GATEWAY_PROBE_URL = (
    'https://www.transfermarkt.com/premier-league/startseite/wettbewerb/GB1'
)
GATEWAY_PROBE_MIN_BODY_BYTES = 60 * 1024
GATEWAY_PROBE_HARD_BYTES = 2 * 1024 * 1024
GATEWAY_PROBE_SOFT_BYTES = 1024 * 1024
GATEWAY_PROBE_LEASE_TTL_SECONDS = 120
GATEWAY_PROBE_MAX_ATTEMPTS = 3

_APPROVAL_FIELDS = (
    'paid_proxy_packet_id',
    'paid_proxy_packet_hash',
    'production_write_packet_id',
    'production_write_packet_hash',
)


def _truthy_env(name: str) -> bool:
    return os.environ.get(name, '').strip().lower() in {
        '1', 'true', 'yes', 'on',
    }


def _probe_gateway_exit(
    *,
    dag_id: str,
    run_id: str,
    lease_provider: Any = None,
    client_factory: Any = None,
) -> dict[str, Any]:
    """Fetch one real page through gateway leases; fail the run if the pool is dead.

    Uses the children's own lease/client path, so a probe that passes means a
    child can reach the source.  The lease is always closed.
    """

    from scrapers.transfermarkt.client import (
        ProxyFilterLeaseProvider,
        TransfermarktHttpClient,
        redact_sensitive,
    )
    from scrapers.transfermarkt.models import (
        ProxyRequiredError,
        SharedTrafficLedger,
    )

    try:
        if lease_provider is None:
            control_url = os.environ.get('TM_PROXY_CONTROL_URL', '').strip()
            if not control_url:
                raise AirflowException(
                    'TM_PROXY_CONTROL_URL is required; direct fallback is '
                    'forbidden'
                )
            lease_provider = ProxyFilterLeaseProvider(control_url)
        client = TransfermarktHttpClient(
            lease_provider=lease_provider,
            traffic_ledger=SharedTrafficLedger(
                hard_provider_bytes=GATEWAY_PROBE_HARD_BYTES,
                soft_provider_bytes=GATEWAY_PROBE_SOFT_BYTES,
                retry_limit=GATEWAY_PROBE_MAX_ATTEMPTS - 1,
            ),
            lease_metadata={
                'dag_id': dag_id,
                'run_id': run_id,
                'task_id': 'plan_exact_scopes',
                'scope': 'gateway_probe',
            },
            lease_ttl_seconds=GATEWAY_PROBE_LEASE_TTL_SECONDS,
            timeout_seconds=30,
            client_factory=client_factory,
        )
        try:
            outcome = client.fetch(
                GATEWAY_PROBE_URL,
                as_json=False,
                max_attempts=GATEWAY_PROBE_MAX_ATTEMPTS,
                label='gateway_probe',
            )
        finally:
            client.close()
    except AirflowException:
        raise
    except (ProxyRequiredError, ConnectionError, TimeoutError) as exc:
        # The gateway refused the lease or the exit/transport failed: a
        # gateway/pool verdict the stall watch classifies as transport.
        raise AirflowException(
            f'шлюз/пул: {type(exc).__name__}: {redact_sensitive(exc)}'
        ) from exc
    except Exception as exc:  # noqa: BLE001 - storage/meter/permit are not the pool
        raise AirflowException(
            f'проба: {type(exc).__name__}: {redact_sensitive(exc)}'
        ) from exc

    status_code = int(outcome.status_code or 0)
    # decoded_body_bytes sums every attempt, blocked ones included; the gate
    # is about the page the last (successful) exit returned.
    value = outcome.value
    if isinstance(value, bytes):
        body_bytes = len(value)
    elif isinstance(value, str):
        body_bytes = len(value.encode('utf-8'))
    else:
        body_bytes = 0
    if str(outcome.error or '').startswith('transport:'):
        failure = str(outcome.error)
    elif status_code != 200:
        failure = f'http={status_code}'
    elif body_bytes <= GATEWAY_PROBE_MIN_BODY_BYTES:
        failure = f'body {body_bytes} байт'
    else:
        failure = None
    if failure is not None:
        raise AirflowException(f'шлюз/пул: {failure}')
    return {
        'url': GATEWAY_PROBE_URL,
        'status_code': status_code,
        'body_bytes': body_bytes,
        'decoded_body_bytes_all_attempts': int(outcome.decoded_body_bytes or 0),
        'provider_metered_bytes': outcome.provider_metered_bytes,
    }


def _planning_now():
    return datetime.now(timezone.utc)


def _planning_monotonic():
    return time.monotonic()


def _bounded_current_planning(function):
    """Share the qualified DagRun deadline with every planning SQL request."""
    @wraps(function)
    def bounded(**context):
        params = context.get('params') or {}
        if (params.get('approval_bundles') or params.get('scopes') or params.get('leagues')
            or not _is_scheduled_run(context) or not _truthy_env(STANDING_POLICY_ENV_GATE)):
            return function(**context)
        qualification = _current_qualification()
        if qualification is None:
            return function(**context)
        from dags.utils.transfermarkt_current_timetable import work_deadline, remaining_work_seconds
        from dags.scripts.run_transfermarkt_current import _bound_connection, _portion_alarm, CurrentPortionError
        from scrapers.transfermarkt.client import CurrentPortionDeadlineExceeded
        from utils import transfermarkt_native_v2 as tm_v2

        started = context['dag_run'].start_date
        if started.tzinfo is None:
            started = started.replace(tzinfo=timezone.utc)
        remaining = remaining_work_seconds(work_deadline(started, reserve_discovery=True), _planning_now())
        if remaining <= 0:
            raise AirflowFailException('qualified current planning reached the whole DagRun deadline')
        deadline = _planning_monotonic() + remaining
        original_connect = tm_v2.connect

        def connect():
            if _planning_monotonic() >= deadline:
                raise CurrentPortionError('current planning deadline prohibits another connection')
            return _bound_connection(original_connect(), deadline, _planning_monotonic)

        try:
            with _portion_alarm(remaining):
                tm_v2.connect = connect
                try:
                    return function(**{**context, '_tm_current_qualification': qualification})
                finally:
                    tm_v2.connect = original_connect
        except (CurrentPortionError, CurrentPortionDeadlineExceeded) as exc:
            # AirflowFailException overrides inherited retry delays for this run.
            raise AirflowFailException('qualified current planning exhausted its whole DagRun deadline') from exc
        except Exception as exc:
            # Continuous portions replace delayed task retries in this lane.
            # A five-minute inherited retry can otherwise hold the DagRun
            # beyond its shared deadline after an ordinary Trino timeout.
            raise AirflowFailException('qualified current planning failed; retry in the next portion') from exc
    return bounded


@_bounded_current_planning
def _preflight_reader_route_for_paid_cycle(**context: Any) -> dict[str, Any]:
    """Pin the live reader revision and inactive slot before any proxy I/O."""

    if not _truthy_env('TM_NATIVE_V2_ENABLED'):
        raise AirflowException(
            'TM_NATIVE_V2_ENABLED must be true before a paid exact cycle'
        )
    from utils import transfermarkt_native_v2 as tm_v2

    conn = tm_v2.connect()
    cur = conn.cursor()
    try:
        state = tm_v2.read_reader_state(cur, allow_missing=True)
        if not state.exists:
            raise AirflowException(
                'Transfermarkt control-plane bootstrap is required before '
                'any paid cycle'
            )
        candidate_slot = tm_v2.inactive_slot(state)
    finally:
        cur.close()
        conn.close()

    # #1387: the read-before-write gate (``verify_reader_views``) is gone —
    # a paid cycle no longer depends on the reader views' shape.  The reader
    # state still pins revision/slot/write mode for the children.
    views = {'verified': False, 'reason': 'read-before-write gate removed (#1387)'}

    return {
        'active_version': state.active_version,
        'active_slot': state.active_slot,
        'candidate_slot': candidate_slot,
        'revision': state.revision,
        'reader_views': views,
        'write_mode': (
            'native-only'
            if state.legacy_writers_disabled_at is not None else 'dual'
        ),
        'paid_io_allowed': True,
    }


def _description_name(item: Any) -> str:
    name = getattr(item, 'name', None)
    if name is not None:
        return str(name)
    if isinstance(item, Sequence) and not isinstance(item, (str, bytes)) and item:
        return str(item[0])
    raise AirflowException('promoted-registry query returned invalid metadata')


def _read_promoted_registry(
    *, registry_snapshot_id: str | None = None, current_only: bool = False,
) -> list[dict[str, Any]]:
    """Read the exact promoted registry snapshot; never discover implicitly."""

    from utils import transfermarkt_native_v2 as tm_v2
    from utils.transfermarkt_scope_planner import build_promoted_registry_query

    if current_only:
        from dags.utils.transfermarkt_denominator_registry import current_denominator_snapshot_id

        registry_snapshot_id = current_denominator_snapshot_id(registry_snapshot_id)
    query = build_promoted_registry_query(
        registry_snapshot_id=registry_snapshot_id or None,
        current_only=current_only,
    )
    conn = tm_v2.connect()
    cur = conn.cursor()
    try:
        cur.execute(query)
        rows = list(cur.fetchall())
        columns = [_description_name(item) for item in (cur.description or ())]
    finally:
        cur.close()
        conn.close()
    if not rows or not columns:
        raise AirflowException(
            'no exact promoted Transfermarkt registry snapshot is available'
        )
    if any(len(row) != len(columns) for row in rows):
        raise AirflowException('promoted-registry row shape is inconsistent')
    records = [dict(zip(columns, row, strict=True)) for row in rows]
    if current_only and registry_snapshot_id and any(
        row.get('registry_snapshot_id') != registry_snapshot_id for row in records
    ):
        raise AirflowException(f'current registry rows differ from expected snapshot {registry_snapshot_id!r}')
    return records


def _approval_bundle(
    bundles: Any,
    *,
    scope_id: str,
) -> dict[str, str]:
    if not isinstance(bundles, Mapping):
        raise AirflowException('params.approval_bundles must be an object')
    value = bundles.get(scope_id)
    if not isinstance(value, Mapping):
        raise AirflowException(
            f'{scope_id}: exact paid/write approval bundle is required'
        )
    result = {field: str(value.get(field, '')).strip() for field in _APPROVAL_FIELDS}
    missing = [field for field, item in result.items() if not item]
    if missing:
        raise AirflowException(
            f'{scope_id}: approval bundle is missing {missing}'
        )
    if len(set(result.values())) != len(result):
        raise AirflowException(
            f'{scope_id}: paid and write approvals must be distinct one-shot packets'
        )
    for field in ('paid_proxy_packet_hash', 'production_write_packet_hash'):
        digest = result[field]
        if len(digest) != 64 or any(ch not in '0123456789abcdef' for ch in digest):
            raise AirflowException(f'{scope_id}: {field} must be a sha256 digest')
    return result


def _is_scheduled_run(context: Mapping[str, Any]) -> bool:
    dag_run = context.get('dag_run')
    if dag_run is not None:
        # A present dag_run is the authority: a missing run_type on it means
        # "not scheduled", never a fall-through to the run_id prefix.
        run_type = getattr(dag_run, 'run_type', None)
        return str(getattr(run_type, 'value', run_type)) == 'scheduled'
    return str(context.get('run_id') or '').startswith('scheduled__')


@_bounded_current_planning
def _plan_exact_scopes(**context: Any) -> list[dict[str, str]]:
    """Build the bounded mapped environments from promoted registry rows."""

    from utils.transfermarkt_scope_planner import plan_transfermarkt_scopes

    ti = context['ti']
    preflight = ti.xcom_pull(task_ids='preflight_reader_route_for_paid_cycle') or {}
    if not preflight.get('paid_io_allowed'):
        raise AirflowException('reader preflight did not allow paid I/O')
    if not os.environ.get('TM_PROXY_CONTROL_URL', '').strip():
        raise AirflowException('TM_PROXY_CONTROL_URL is required; direct fallback is forbidden')

    params = dict(context.get('params') or {})
    journal = Path(str(params.get('approval_journal') or '')).expanduser()
    if not journal.is_absolute():
        raise AirflowException('params.approval_journal must be an absolute path')
    approved_root = Path('/opt/airflow/logs/transfermarkt-approvals')
    if journal != approved_root and approved_root not in journal.parents:
        raise AirflowException('approval journal must be under Airflow logs')

    # A non-empty explicit approval_bundles always wins. The standing policy
    # covers only the scheduler's own runs with empty selectors, behind an env
    # gate: any manual trigger — including one that names scopes/leagues and so
    # skips the planner's dueness filter — keeps the one-shot ritual (the
    # operator has scripts/prepare_transfermarkt_scope_approvals.py for that).
    approval_mode = 'one_shot'
    standing_policy = None
    if (
        not params.get('approval_bundles')
        and not params.get('scopes')
        and not params.get('leagues')
        and _is_scheduled_run(context)
        and _truthy_env(STANDING_POLICY_ENV_GATE)
    ):
        try:
            from dags.scripts.run_transfermarkt_scope_cycle import (
                validate_standing_policy_for_scope_cycle,
            )
        except ModuleNotFoundError:
            from scripts.run_transfermarkt_scope_cycle import (
                validate_standing_policy_for_scope_cycle,
            )
        from utils.transfermarkt_approval import load_standing_policy

        if (
            int(params['proxy_request_limit']) != PROXY_REQUEST_LIMIT
            or int(params['proxy_retry_limit']) != PROXY_RETRY_LIMIT
        ):
            raise AirflowException(
                'standing-policy runs require the pinned '
                f'{PROXY_REQUEST_LIMIT}/{PROXY_RETRY_LIMIT} request/retry limits'
            )
        standing_policy = load_standing_policy(STANDING_POLICY_PATH)
        validate_standing_policy_for_scope_cycle(
            standing_policy,
            write_mode=str(preflight['write_mode']),
            cycle_budget_bytes=PROVIDER_HARD_CAP_BYTES,
            request_limit=PROXY_REQUEST_LIMIT,
            retry_limit=PROXY_RETRY_LIMIT,
        )
        approval_mode = 'standing_policy'

    from dags.utils.transfermarkt_club_values import club_values_enabled
    collect_club_values = standing_policy is not None and club_values_enabled(standing_policy)
    qualification = (context.get('_tm_current_qualification') or _current_qualification()) if approval_mode == 'standing_policy' else None
    registry_options: dict[str, Any] = {'registry_snapshot_id': str(params.get('registry_snapshot_id') or '')}
    if qualification is not None:
        registry_options['current_only'] = True
    registry_rows = _read_promoted_registry(**registry_options)
    if qualification is not None:
        return _plan_current_portion(
            context, registry_rows, preflight, qualification,
            collect_club_values=collect_club_values,
        )
    plan = plan_transfermarkt_scopes(
        params,
        parent_cycle_id=str(context['run_id']),
        registry_rows=registry_rows,
        max_batch_size=int(params['max_batch']),
        selection_mode='current_only',
    )
    if not plan.mapped_payloads:
        raise AirflowException('promoted registry produced no exact due scope')

    mapped_envs: list[dict[str, str]] = []
    used_approvals: set[str] = set()
    for payload in plan.mapped_payloads:
        scope_id = str(payload['scope_id'])
        approval = None
        if approval_mode == 'one_shot':
            approval = _approval_bundle(
                params.get('approval_bundles'), scope_id=scope_id,
            )
            identities = set(approval.values())
            overlap = identities & used_approvals
            if overlap:
                raise AirflowException(
                    f'{scope_id}: one-shot approval identity is reused: '
                    f'{sorted(overlap)}'
                )
            used_approvals.update(identities)
        refresh_mode = str(params['refresh_mode'])
        if refresh_mode == 'auto':
            edition_record = payload.get('edition_record') or {}
            if not isinstance(edition_record, Mapping):
                raise AirflowException(f'{scope_id}: edition_record is invalid')
            refresh_mode = (
                'current' if bool(edition_record.get('current')) else 'historical'
            )
        environment = {
            'PYTHONPATH': '/opt/airflow:/opt/airflow/dags',
            'PATH': '/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin',
            'HOME': '/home/airflow',
            'TM_REQUIRE_METERED_PROXY': 'true',
            'TM_DAG_ID': str(context['dag'].dag_id),
            'TM_RUN_ID': str(context['run_id']),
            'TM_TASK_ID': 'run_exact_child_cycle',
            'TM_SCOPE_ID': scope_id,
            'TM_SCOPE_PAYLOAD_JSON': json.dumps(
                payload, sort_keys=True, separators=(',', ':'),
            ),
            'TM_READER_REVISION': str(int(preflight['revision'])),
            'TM_CANDIDATE_SLOT': str(preflight['candidate_slot']),
            'TM_WRITE_MODE': str(preflight['write_mode']),
            'TM_APPROVAL_MODE': approval_mode,
            'TM_MV_TRANSFERS_LIMIT': str(int(params['mv_transfers_limit'])),
            'TM_REFRESH_MODE': refresh_mode,
            'TM_COACH_HISTORY_TTL_DAYS': str(
                int(params['coach_history_ttl_days'])
            ),
            'TM_PROXY_LEASE_TTL_SECONDS': str(
                int(params['proxy_lease_ttl_seconds'])
            ),
            'TM_CHECKPOINT_TTL_DAYS': str(
                int(params['checkpoint_ttl_days'])
            ),
            'TM_ENTITY_TIMEOUT_SECONDS': str(
                int(params['entity_timeout_seconds'])
            ),
            'TM_PROVIDER_HARD_CAP_BYTES': str(PROVIDER_HARD_CAP_BYTES),
            'TM_PROVIDER_SOFT_STOP_BYTES': str(PROVIDER_SOFT_STOP_BYTES),
            'TM_PROXY_REQUEST_LIMIT': str(int(params['proxy_request_limit'])),
            'TM_PROXY_RETRY_LIMIT': str(int(params['proxy_retry_limit'])),
            'TM_PARENT_REQUEST_LIMIT': str(PARENT_REQUEST_LIMIT),
            'TM_PARENT_RETRY_LIMIT': str(PARENT_RETRY_LIMIT),
            'TM_PENDING_CHECKPOINT_DIR': PENDING_CHECKPOINT_DIR,
            'TM_CLUB_VALUES_ENABLED': 'true' if collect_club_values else 'false',
        }
        if approval_mode == 'standing_policy':
            environment.update({
                'TM_STANDING_POLICY_PATH': STANDING_POLICY_PATH,
                'TM_STANDING_POLICY_SHA256': standing_policy.policy_hash,
            })
        else:
            environment.update({
                'TM_APPROVAL_JOURNAL': str(journal),
                'TM_PAID_APPROVAL_PACKET_ID': approval['paid_proxy_packet_id'],
                'TM_PAID_APPROVAL_PACKET_HASH': approval[
                    'paid_proxy_packet_hash'
                ],
                'TM_WRITE_APPROVAL_PACKET_ID': approval[
                    'production_write_packet_id'
                ],
                'TM_WRITE_APPROVAL_PACKET_HASH': approval[
                    'production_write_packet_hash'
                ],
            })
        mapped_envs.append(environment)
    # #1389: the gateway probe is the one paid request before the children.  It
    # runs only in the scheduled standing-policy run, after the policy above was
    # fully validated; a manual one-shot run skips it, so a packet the child
    # would refuse never costs a probe.  A dead pool fails the run here, one
    # task, before any mapped child starts.
    if approval_mode == 'standing_policy':
        _probe_gateway_exit(
            dag_id=str(context['dag'].dag_id), run_id=str(context['run_id']),
        )
    else:
        logger.info('проба сети пропущена: ручной ран с пакетом одобрений')
    return mapped_envs


def _load_json_object(path: str, *, label: str) -> dict[str, Any]:
    file_path = Path(path)
    if not file_path.is_absolute() or not file_path.is_file():
        raise AirflowException(f'{label} is missing: {path}')
    try:
        value = json.loads(file_path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as exc:
        raise AirflowException(f'{label} is unreadable: {path}') from exc
    if not isinstance(value, dict):
        raise AirflowException(f'{label} must contain a JSON object: {path}')
    return value


def _sql_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _read_completed_scope_manifest_rows(
    *, reader_revision: int,
) -> list[dict[str, Any]]:
    """Read every exact child manifest accumulated by earlier bounded batches.

    The slot is cumulative: a bounded batch buys at most eight of the ~9.7k
    target scopes, so an inactive slot can only ever be assembled by adding this
    batch to everything earlier batches already proved.

    Two things are therefore deliberately NOT filtered here.  Age: a settled
    edition's manifest is evidence forever, and evicting it after a week would
    destroy accumulated coverage faster than a bounded daily crawl could re-earn
    it.  Registry snapshot: the snapshot id is a hash over every page of the
    source registry, so any byte that moves on the site mints a new one and
    discovery runs monthly — filtering on it emptied the pool at every rotation
    and made the target unreachable in principle.  What a manifest captured does
    not change when the registry is re-read; whether the registry still means
    the same thing by that scope is checked by the caller, scope by scope.
    """

    from utils import transfermarkt_native_v2 as tm_v2
    from utils.transfermarkt_scope_state import (
        SCOPE_COMPLETION_STATUS,
        SCOPE_MANIFEST_TABLE,
    )

    conn = tm_v2.connect()
    cur = conn.cursor()
    try:
        cur.execute(f"""
SELECT parent_cycle_id, child_cycle_id, scope_id, competition_id, edition_id,
       canonical_competition_id, canonical_season, registry_snapshot_id,
       capture_revision, parser_revision, schema_revision, reader_revision,
       entity_manifest_json, manifest_digest, status, committed_at, is_fresh
FROM (
    SELECT *,
           committed_at >= CURRENT_TIMESTAMP
               - INTERVAL '{SCOPE_SET_COVERAGE_MAX_AGE_DAYS}' DAY AS is_fresh,
           ROW_NUMBER() OVER (
               PARTITION BY scope_id
               ORDER BY committed_at DESC, reader_revision DESC
           ) AS rn
    FROM {SCOPE_MANIFEST_TABLE}
    WHERE status = {_sql_literal(SCOPE_COMPLETION_STATUS)}
      AND reader_revision <= {int(reader_revision)}
)
WHERE rn = 1
ORDER BY scope_id
""")
        rows = list(cur.fetchall())
        columns = [_description_name(item) for item in (cur.description or ())]
    finally:
        cur.close()
        conn.close()
    if rows and (not columns or any(len(row) != len(columns) for row in rows)):
        raise AirflowException('persisted scope-manifest row shape is inconsistent')
    return [dict(zip(columns, row, strict=True)) for row in rows]


def _manifest_from_ops_row(value: Mapping[str, Any]):
    from utils import transfermarkt_native_v2 as tm_v2
    from utils.transfermarkt_scope_state import (
        SCOPE_COMPLETION_STATUS,
        ScopeManifest,
        ScopeManifestError,
    )

    try:
        entity_value = value['entity_manifest_json']
        if isinstance(entity_value, str):
            entity_value = json.loads(entity_value)
        if not isinstance(entity_value, Mapping) or set(entity_value) != {
            'entities', 'dq_evidence',
        }:
            raise ScopeManifestError(
                'persisted entity manifest must contain entities and dq_evidence'
            )
        manifest = ScopeManifest.from_mapping({
            key: value[key]
            for key in (
                'parent_cycle_id', 'child_cycle_id', 'scope_id',
                'competition_id', 'edition_id', 'canonical_competition_id',
                'canonical_season', 'registry_snapshot_id', 'capture_revision',
                'parser_revision', 'schema_revision', 'reader_revision',
            )
        } | {
            'entities': entity_value['entities'],
            'dq_evidence': entity_value['dq_evidence'],
        })
        manifest.validate(tm_v2.NATIVE_ENTITIES)
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ScopeManifestError('persisted scope manifest is invalid') from exc
    if str(value.get('status')) != SCOPE_COMPLETION_STATUS:
        raise ScopeManifestError(f'{manifest.scope_id}: scope is not complete')
    if manifest.digest != str(value.get('manifest_digest') or ''):
        raise ScopeManifestError(
            f'{manifest.scope_id}: persisted manifest digest mismatch'
        )
    return manifest


def _registry_meaning_drifted(manifest, target: Mapping[str, Any]) -> bool:
    """Does the promoted registry still mean by this scope what was captured?

    Only the attributes that change the meaning of the captured rows are
    compared: the canonical identity the scope is published under, and the
    classification that decided which entities were applicable to it.  A new
    registry snapshot that merely re-read the same competition changes none of
    them, and the manifest stays valid evidence.
    """

    capture = manifest.dq_evidence['scope_capture']
    stated = {
        'canonical_competition_id': str(manifest.canonical_competition_id),
        'canonical_season': str(manifest.canonical_season),
        'competition_type': str(capture['competition_type']),
        'team_type': str(capture['team_type']),
        'gender': str(capture['gender']),
        'age_category': str(capture['age_category']),
    }
    for field, captured in stated.items():
        expected = target.get(field)
        if expected in (None, ''):
            continue
        if str(expected) != captured:
            return True
    return False


def _build_scope_set(
    planned_envs: Sequence[Mapping[str, str]],
    preflight: Mapping[str, Any],
    *,
    target_scopes: Sequence[Mapping[str, Any]] | None = None,
    persisted_manifest_rows: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Validate exact immutable manifests and the shared provider ledger."""

    from utils import transfermarkt_native_v2 as tm_v2
    from utils.transfermarkt_scope_state import (
        CAPTURE_REVISION,
        ScopeManifest,
        ScopeManifestError,
        ScopeSetManifest,
        aggregate_traffic,
    )

    if not planned_envs:
        raise AirflowException('scope-set gate received no mapped scopes')
    manifests = []
    payloads = []
    ledger_paths: set[str] = set()
    try:
        for environment in planned_envs:
            payload = json.loads(environment['TM_SCOPE_PAYLOAD_JSON'])
            manifest_value = _load_json_object(
                payload['result_paths']['scope_manifest'],
                label=f"{payload['scope_id']} scope manifest",
            )
            manifest = ScopeManifest.from_mapping(manifest_value)
            manifest.validate(tm_v2.NATIVE_ENTITIES)
            if manifest_value.get('manifest_digest') != manifest.digest:
                raise AirflowException(
                    f"{payload['scope_id']}: immutable manifest digest mismatch"
                )
            # A scope crawled under the standing policy must carry that exact
            # policy inside its manifest hash: the schedule has no one-shot
            # packet and no journal, so this is the only authorization trace it
            # leaves, and an unsigned manifest would make the trace optional.
            policy_hash = environment.get('TM_STANDING_POLICY_SHA256')
            stated_policy = manifest.dq_evidence.get('standing_policy_hash')
            if environment.get('TM_APPROVAL_MODE') == 'standing_policy':
                if stated_policy != policy_hash:
                    raise AirflowException(
                        f"{payload['scope_id']}: manifest does not carry the "
                        'standing policy that authorized it'
                    )
            elif stated_policy is not None:
                raise AirflowException(
                    f"{payload['scope_id']}: one-shot scope claims a standing "
                    'policy authorization'
                )
            expected_identity = {
                'parent_cycle_id': payload['parent_cycle_id'],
                'child_cycle_id': payload['child_cycle_id'],
                'scope_id': payload['scope_id'],
                'competition_id': payload['competition_id'],
                'edition_id': payload['edition_id'],
                'canonical_competition_id': payload[
                    'canonical_competition_id'
                ],
                'canonical_season': payload['canonical_season'],
                'registry_snapshot_id': payload['registry_snapshot_id'],
                'reader_revision': int(preflight['revision']),
            }
            actual_identity = {
                key: getattr(manifest, key) for key in expected_identity
            }
            if actual_identity != expected_identity:
                raise AirflowException(
                    f"{payload['scope_id']}: scope manifest identity drift"
                )
            manifests.append(manifest)
            payloads.append(payload)
            ledger_paths.add(str(payload['parent_ledger']['path']))
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise AirflowException('mapped scope payload is invalid') from exc
    except ScopeManifestError as exc:
        raise AirflowException(f'scope manifest failed closed: {exc}') from exc

    if len(ledger_paths) != 1:
        raise AirflowException('mapped scopes do not share one parent proxy ledger')
    # #1387: the ingest parent cycle has no byte cap, so only the traffic
    # totals are reconciled against the parent ledger.
    traffic = aggregate_traffic(manifests)
    ledger = _load_json_object(next(iter(ledger_paths)), label='parent proxy ledger')
    required_ledger = {
        'provider_metered_bytes': traffic['provider_metered_bytes'],
        'requests': traffic['requests'],
        'retries': traffic['retries'],
    }
    if any(
        int(ledger.get(key, -1)) != value for key, value in required_ledger.items()
    ):
        raise AirflowException('parent proxy ledger disagrees with scope manifests')

    current_manifests = tuple(manifests)
    targets = {
        str(item['scope_id']): item
        for item in (dict(value) for value in target_scopes or ())
    }
    if not targets:
        targets = {
            item.scope_id: {'scope_id': item.scope_id, 'current': False}
            for item in current_manifests
        }
    if len(targets) != len(tuple(target_scopes or targets)):
        raise AirflowException('registry slot target contains empty/duplicate scope ids')
    target_ids = set(targets)
    current_identity = {
        (
            item.capture_revision, item.parser_revision, item.schema_revision,
        )
        for item in current_manifests
    }
    if len(current_identity) != 1:
        raise AirflowException('current bounded batch has mixed capture revisions')
    capture, parser, schema = next(iter(current_identity))
    # The capture revision is the contract every member of a slot must share.
    # Pin it to the canon: it once defaulted to a per-batch selection hash, and
    # the two manifests that were captured under that default can never join a
    # slot again.  A drift here must fail the cycle, not orphan its evidence.
    if capture != CAPTURE_REVISION:
        raise AirflowException(
            f'bounded batch states capture revision {capture!r}; the canon is '
            f'{CAPTURE_REVISION!r} and a slot may only hold one contract'
        )
    batch_snapshots = {item.registry_snapshot_id for item in current_manifests}
    if len(batch_snapshots) != 1:
        raise AirflowException(
            'bounded batch spans registry snapshots: '
            f'{sorted(batch_snapshots)}'
        )
    registry = next(iter(batch_snapshots))
    by_scope = {item.scope_id: item for item in current_manifests}
    stale: list[str] = []
    drifted: list[str] = []
    incompatible: list[str] = []
    retired: list[str] = []
    for row in persisted_manifest_rows:
        try:
            candidate = _manifest_from_ops_row(row)
        except ScopeManifestError as exc:
            raise AirflowException(f'persisted scope manifest failed closed: {exc}') from exc
        if candidate.scope_id in by_scope:
            continue
        if candidate.scope_id not in target_ids:
            # The promoted registry no longer targets this scope at all: the
            # competition was retired, or the edition deactivated.  Dropping it
            # from the slot is correct — but it is a coverage change and it is
            # named, not silent.  (A scope the registry still targets but now
            # describes differently is a DIFFERENT case; see below.)
            retired.append(candidate.scope_id)
            continue
        # The manifest's registry snapshot is NOT compared: a snapshot id is a
        # hash over the whole source registry, so it changes whenever anything
        # anywhere on the site moves, and requiring the slot's members to share
        # one wiped every earlier batch at each discovery run.  What must still
        # hold is that the promoted registry still means the same thing by this
        # scope — same canonical identity, same classification.  If it does not,
        # what was captured no longer describes what the registry now targets,
        # and the scope has to be crawled again.
        if (
            candidate.capture_revision,
            candidate.parser_revision,
            candidate.schema_revision,
        ) != (capture, parser, schema):
            incompatible.append(candidate.scope_id)
            continue
        if _registry_meaning_drifted(candidate, targets[candidate.scope_id]):
            drifted.append(candidate.scope_id)
            continue
        if int(candidate.reader_revision) > int(preflight['revision']):
            raise AirflowException(
                f'{candidate.scope_id}: persisted reader revision is from the future'
            )
        # A stale current edition stays IN the slot: dropping it would shrink
        # the slot, and a slot that can shrink can never pass the cutover
        # monotonicity gate again.  Its age is carried into readiness, where it
        # gates the reader flip instead.
        if (
            bool(targets[candidate.scope_id].get('current'))
            and not bool(row.get('is_fresh', True))
        ):
            stale.append(candidate.scope_id)
        by_scope[candidate.scope_id] = candidate
    unexpected = sorted(set(by_scope) - target_ids)
    if unexpected:
        raise AirflowException(
            f'bounded batch contains scopes outside promoted slot target: {unexpected}'
        )
    missing = sorted(target_ids - set(by_scope))
    complete_manifests = tuple(by_scope[key] for key in sorted(by_scope))
    # The slot is promoted with whatever it has proved so far; how much of the
    # target that is, is reported, not gated.  Demanding the whole target here
    # was unsatisfiable by construction: at eight scopes per bounded daily batch
    # the 9.7k-scope target takes months, and a 7-day eviction of the evidence
    # made the collected part expire faster than the rest could be bought.
    scope_set = ScopeSetManifest.build(
        complete_manifests,
        expected_entities=tm_v2.NATIVE_ENTITIES,
        reader_revision=int(preflight['revision']),
        # The slot is bound to the promoted snapshot this batch was planned
        # against; its members may predate it.
        registry_snapshot_id=registry,
    )
    parent_ids = {str(payload['parent_cycle_id']) for payload in payloads}
    if len(parent_ids) != 1:
        raise AirflowException('scope set spans multiple parent cycles')
    continuation_required = any(
        bool(payload.get('continuation_required')) for payload in payloads
    )
    remaining_count = max(
        (int(payload.get('remaining_count', 0)) for payload in payloads),
        default=0,
    )
    return {
        'parent_cycle_id': next(iter(parent_ids)),
        'scope_set_id': scope_set.scope_set_id,
        'scope_set_manifest': scope_set.as_dict(),
        'scope_count': len(complete_manifests),
        'coverage_target_count': len(target_ids),
        'coverage_complete': not missing,
        'coverage_ratio': len(complete_manifests) / len(target_ids),
        'missing_scope_count': len(missing),
        'missing_scope_ids': missing[:MAX_REPORTED_SCOPE_IDS],
        'registry_snapshot_id': registry,
        'stale_current_scope_count': len(stale),
        'stale_current_scope_ids': sorted(stale)[:MAX_REPORTED_SCOPE_IDS],
        'registry_drift_scope_count': len(drifted),
        'registry_drift_scope_ids': sorted(drifted)[:MAX_REPORTED_SCOPE_IDS],
        'retired_scope_count': len(retired),
        'retired_scope_ids': sorted(retired)[:MAX_REPORTED_SCOPE_IDS],
        'incompatible_capture_scope_count': len(incompatible),
        'incompatible_capture_scope_ids': (
            sorted(incompatible)[:MAX_REPORTED_SCOPE_IDS]
        ),
        'traffic': aggregate_traffic(complete_manifests),
        'current_batch_traffic': traffic,
        'candidate_slot': str(preflight['candidate_slot']),
        'reader_revision': int(preflight['revision']),
        'continuation_required': continuation_required or bool(missing),
        'remaining_count': max(remaining_count, len(missing)),
    }


class _UpstreamFailureAlreadyReported(AirflowFailException):
    """Preflight/planning failed and already sent its own alert."""


def _failure_class(scope_status: Mapping[str, Any] | None) -> str:
    if not scope_status:
        return 'unknown'  # no status written during this run
    error = str(scope_status.get('error') or '')
    if 'transport:' in error:
        return 'transport'
    return str(scope_status.get('error_type') or 'unknown')


def _read_child_scope_status(
    env: Mapping[str, Any], *, not_before: datetime | None = None,
) -> dict[str, Any] | None:
    """The child's scope-status.json, only if written during this dag run.

    A child killed by its execution_timeout writes nothing; a file left by an
    earlier run/try must not lend it a stale class.
    """

    try:
        payload = json.loads(str(env['TM_SCOPE_PAYLOAD_JSON']))
        base_dir = Path(str(payload['result_paths']['base_dir']))
        path = base_dir / 'scope-status.json'
        if not_before is not None and path.stat().st_mtime < not_before.timestamp():
            return None
        status = json.loads(path.read_text())
    except (KeyError, TypeError, ValueError, OSError):
        return None
    return status if isinstance(status, dict) else None


def _raise_on_failed_children(context: Mapping[str, Any]) -> None:
    """Turn red mapped children into one aggregate failure (one TG per run).

    The children carry no failure callback; this task runs ``all_done`` and is
    the single alert point.  If planning never produced children, the failed
    upstream task has already alerted — fail without a second message.
    """

    dag_run = context['dag_run']
    children = [
        item for item in dag_run.get_task_instances()
        if item.task_id == 'run_exact_child_cycle'
    ]
    states = [str(getattr(item.state, 'value', item.state)) for item in children]
    if not children or 'upstream_failed' in states:
        raise _UpstreamFailureAlreadyReported(
            'preflight/planning failed before any scope ran; alerted upstream'
        )
    failed = [item for item in children if str(
        getattr(item.state, 'value', item.state)
    ) == 'failed']
    if not failed:
        return
    planned_envs = context['ti'].xcom_pull(task_ids='plan_exact_scopes') or []
    classes: dict[str, int] = {}
    for item in failed:
        index = int(getattr(item, 'map_index', -1))
        env = planned_envs[index] if 0 <= index < len(planned_envs) else {}
        failure = _failure_class(_read_child_scope_status(
            env, not_before=getattr(dag_run, 'start_date', None),
        ))
        classes[failure] = classes.get(failure, 0) + 1
    rendered = ', '.join(f'{name}: {count}' for name, count in sorted(classes.items()))
    raise AirflowFailException(
        f'{len(failed)} из {len(children)} кусков красные, классы: {{{rendered}}}'
    )


def _scope_set_failure_callback(context: Mapping[str, Any]) -> None:
    if isinstance(context.get('exception'), _UpstreamFailureAlreadyReported):
        return
    telegram_on_failure(context)


def _validate_scope_set(**context: Any) -> dict[str, Any]:
    environments = context['ti'].xcom_pull(task_ids='plan_exact_scopes') or []
    current_reports = [item['TM_CURRENT_REPORT'] for item in environments if item.get('TM_CURRENT_REPORT')]
    if current_reports:
        if len(current_reports) != 1 or len(environments) != 1:
            raise AirflowException('current portion must own exactly one sequential writer')
        report = _load_json_object(current_reports[0], label='current portion report')
        if report.get('cycle_id') != str(context['run_id']):
            raise AirflowException('current portion report belongs to another run')
        if report.get('fatal_error'):
            raise AirflowException(f"current portion failed: {report['fatal_error']}")
        # Individual failures remain in the report and durable retry queue.
        # They cannot erase Bronze commits/checks of successful scopes.
        report['promotion_ready'] = False
        return report
    _raise_on_failed_children(context)
    ti = context['ti']
    planned_envs = ti.xcom_pull(task_ids='plan_exact_scopes') or []
    preflight = (
        ti.xcom_pull(task_ids='preflight_reader_route_for_paid_cycle') or {}
    )
    from utils.transfermarkt_scope_planner import eligible_registry_scopes

    params = dict(context.get('params') or {})
    registry_rows = _read_promoted_registry(
        registry_snapshot_id=str(params.get('registry_snapshot_id') or ''),
    )
    targets = eligible_registry_scopes(registry_rows)
    snapshot_ids = {
        str(row.get('registry_snapshot_id') or '') for row in registry_rows
    }
    if len(snapshot_ids) != 1 or '' in snapshot_ids:
        raise AirflowException('promoted registry rows do not share one snapshot')
    persisted_rows = _read_completed_scope_manifest_rows(
        reader_revision=int(preflight['revision']),
    )
    result = _build_scope_set(
        planned_envs,
        preflight,
        target_scopes=[item.as_dict() for item in targets],
        persisted_manifest_rows=persisted_rows,
    )
    # The slot is frozen against the snapshot this paid batch was planned under.
    if result['registry_snapshot_id'] != next(iter(snapshot_ids)):
        raise AirflowException(
            'bounded batch was captured under another registry snapshot than '
            'the promoted one'
        )

    # No reader transition may race the paid cycle or its Silver build.
    from utils import transfermarkt_native_v2 as tm_v2

    conn = tm_v2.connect()
    cur = conn.cursor()
    try:
        state = tm_v2.read_reader_state(cur, allow_missing=False)
    finally:
        cur.close()
        conn.close()
    if (
        state.revision != result['reader_revision']
        or tm_v2.inactive_slot(state) != result['candidate_slot']
    ):
        raise AirflowException('reader revision/candidate slot changed during crawl')
    explicit_scope_selection = bool(
        params.get('scopes') or params.get('leagues')
    )
    result['explicit_scope_selection'] = explicit_scope_selection
    # The cumulative slot is always promotable to the INACTIVE slot: it is the
    # sum of every scope this crawl has ever proved under the promoted registry
    # snapshot, and every bounded batch only adds to it.  What the slot still
    # owes — the uncaptured share of the target, and the career-fact debt inside
    # the captured part — is carried into the readiness report and blocks the
    # reader cutover there, not the build here.
    result['promotion_ready'] = True
    result['transform_conf'] = {
        'transfermarkt_parent_cycle_id': result['parent_cycle_id'],
        'transfermarkt_scope_set_id': result['scope_set_id'],
        'transfermarkt_scope_set_manifest': result['scope_set_manifest'],
        'transfermarkt_reader_revision': result['reader_revision'],
        'transfermarkt_candidate_slot': result['candidate_slot'],
    }
    if result['coverage_complete']:
        result['next_action'] = (
            'issue fresh exact Silver and Gold production-write packets, then '
            'trigger dag_transform_transfermarkt_silver with transform_conf '
            'plus the packet refs and approval journal'
        )
    else:
        result['next_action'] = (
            f"promote this cumulative slot ({result['scope_count']}/"
            f"{result['coverage_target_count']} target scopes) through "
            'dag_transform_transfermarkt_silver; keep capturing the remaining '
            'scopes — the reader cutover stays blocked by the readiness gates '
            'until the slot covers the legacy branch and its career debt falls '
            'under the ceiling'
        )
    return result


def _daily_bronze_dq(**context) -> dict[str, Any]:
    """Independent read-only control task, including failed/unqualified ingest."""
    from utils import transfermarkt_daily_dq as daily
    from utils import transfermarkt_native_v2 as native

    conn = native.connect()
    cur = conn.cursor()
    try:
        report = daily.run_daily_bronze_dq(cur, run_id=str(context['run_id']))
    finally:
        cur.close()
        conn.close()
    logger.info(daily.format_daily_dq_summary(report))
    if not report.get('completed') or report.get('status') == 'RED':
        raise AirflowException(
            'daily Bronze DQ ' + str(report.get('status')) + ': '
            + str(report.get('execution_errors') or report.get('errors') or 'incomplete audit')
        )
    return report


# The isolated Bronze release selects the new parser. Other deployments keep their
# existing DAG graph until they explicitly migrate; a misspelled mode fails closed.
_engine = os.environ.get("TM_INGEST_ENGINE", "native_v2")
if _engine == "core":
    from utils.transfermarkt_core_dag import build_core_dag

    dag = build_core_dag()
elif _engine == "daily_refresh":
    from utils.transfermarkt_daily_refresh_dag import build_daily_refresh_dag

    dag = build_daily_refresh_dag()
elif _engine == "native_v2":
    with DAG(
        dag_id='dag_ingest_transfermarkt',
        default_args={**SCRAPER_ARGS, 'pool': 'transfermarkt_control'},
        description='Bounded registry-driven Transfermarkt native-v2 ingest',
        schedule=_current_schedule(),
        start_date=datetime(2024, 1, 1),
        catchup=False,
        render_template_as_native_obj=True,
        tags=DAG_TAGS.get(
            'transfermarkt', ['scraping', 'transfermarkt', 'bronze', 'football'],
        ),
        max_active_runs=1,
        params={
            'scopes': Param(default=[], type='array'),
            'leagues': Param(default=[], type='array'),
            'season': Param(
                default=None,
                type=['null', 'integer'],
                minimum=1900,
                maximum=CURRENT_SEASON + 1,
            ),
            'registry_snapshot_id': Param(default='', type='string'),
            'max_batch': Param(
                default=MAX_SCOPE_BATCH, type='integer', minimum=1,
                maximum=MAX_SCOPE_BATCH,
            ),
            'approval_journal': Param(default=APPROVAL_JOURNAL, type='string'),
            'approval_bundles': Param(default={}, type='object'),
            'mv_transfers_limit': Param(
                default=MV_HISTORY_DAILY_LIMIT,
                type='integer', minimum=1, maximum=MV_HISTORY_DAILY_LIMIT,
            ),
            'refresh_mode': Param(
                default='auto', type='string',
                enum=['auto', 'current', 'historical', 'force'],
            ),
            'coach_history_ttl_days': Param(
                default=COACH_HISTORY_TTL_DAYS,
                type='integer', minimum=1, maximum=90,
            ),
            'checkpoint_ttl_days': Param(
                default=CHECKPOINT_TTL_DAYS,
                type='integer', minimum=1, maximum=90,
            ),
            'proxy_lease_ttl_seconds': Param(
                default=3600, type='integer', minimum=60, maximum=3600,
            ),
            'proxy_request_limit': Param(
                default=PROXY_REQUEST_LIMIT,
                type='integer', minimum=1, maximum=PROXY_REQUEST_LIMIT,
            ),
            'proxy_retry_limit': Param(
                default=PROXY_RETRY_LIMIT,
                type='integer', minimum=0, maximum=PROXY_RETRY_LIMIT,
            ),
            'entity_timeout_seconds': Param(
                default=DEFAULT_ENTITY_TIMEOUT_SECONDS, type='integer',
                minimum=60, maximum=DEFAULT_ENTITY_TIMEOUT_SECONDS,
            ),
        },
        doc_md="""
        The scheduled run reads only the promoted central competition registry.
        Empty selectors mean all due eligible senior-men scopes, capped at eight.
        A non-empty params.approval_bundles keeps the manual ritual: every mapped
        child needs separate one-shot paid-proxy and production-write approvals.
        Only a run_type=scheduled run with empty bundles and empty scopes/leagues
        selectors, and TM_STANDING_POLICY_ENABLED=true, is instead covered by the
        committed standing approval policy
        (dags/configs/transfermarkt/standing_approval_policy.json), whose caps must
        equal the pinned wrapper limits and whose sha256 is re-verified by each
        child. Any manual trigger — with or without explicit selectors — and any
        run without the gate still fails closed without exact one-shot bundles
        (scripts/prepare_transfermarkt_scope_approvals.py issues them). Unknown
        classification, missing approval, missing manifest, unknown provider
        traffic, reader drift, or DQ failure blocks scope-set completion.
        Silver/Gold are a second Airflow phase because their exact
        one-shot approvals can only be issued after this DAG computes scope_set_id.
        Scheduled empty selectors are capture-only; only an explicit bounded
        scopes/leagues run can become promotion-ready.
        """,
    ) as dag:
        daily_bronze_dq_task = PythonOperator(
            task_id='daily_bronze_dq',
            python_callable=_daily_bronze_dq,
            pool='transfermarkt_control',
            retries=1,
            retry_delay=timedelta(minutes=5),
            execution_timeout=timedelta(minutes=10),
            do_xcom_push=False,
            # Preserve #1393's single run notification; the audit records RED locally.
            on_failure_callback=None,
        )

        preflight_reader_route_task = PythonOperator(
            task_id='preflight_reader_route_for_paid_cycle',
            python_callable=_preflight_reader_route_for_paid_cycle,
        )

        plan_exact_scopes_task = PythonOperator(
            task_id='plan_exact_scopes',
            python_callable=_plan_exact_scopes,
            # #1389: the plan ends with the paid gateway probe — one probe per run,
            # not one per retry.
            retries=0,
        )

        run_exact_child_cycle_task = TransfermarktBashOperator.partial(
            task_id='run_exact_child_cycle',
            bash_command=r'''set -euo pipefail
    cd /opt/airflow
    if [ -n "${TM_CURRENT_JOB:-}" ]; then
      exec python dags/scripts/run_transfermarkt_current.py \
        --job "$TM_CURRENT_JOB" --report "$TM_CURRENT_REPORT"
    fi
    case "$TM_APPROVAL_MODE" in
      standing_policy)
        approval_args=(
          --standing-policy "$TM_STANDING_POLICY_PATH"
          --standing-policy-sha256 "$TM_STANDING_POLICY_SHA256"
        )
        ;;
      one_shot)
        approval_args=(
          --approval-journal "$TM_APPROVAL_JOURNAL"
          --paid-proxy-approval-packet-id "$TM_PAID_APPROVAL_PACKET_ID"
          --paid-proxy-approval-packet-hash "$TM_PAID_APPROVAL_PACKET_HASH"
          --production-write-approval-packet-id "$TM_WRITE_APPROVAL_PACKET_ID"
          --production-write-approval-packet-hash "$TM_WRITE_APPROVAL_PACKET_HASH"
        )
        ;;
      *)
        echo "unknown TM_APPROVAL_MODE: $TM_APPROVAL_MODE" >&2
        exit 1
        ;;
    esac
    python dags/scripts/run_transfermarkt_scope_cycle.py \
      --payload-json "$TM_SCOPE_PAYLOAD_JSON" \
      --reader-revision "$TM_READER_REVISION" \
      --candidate-slot "$TM_CANDIDATE_SLOT" \
      --write-mode "$TM_WRITE_MODE" \
      "${approval_args[@]}" \
      --career-window-limit "$TM_MV_TRANSFERS_LIMIT" \
      --refresh-mode "$TM_REFRESH_MODE" \
      --coach-history-ttl-days "$TM_COACH_HISTORY_TTL_DAYS" \
      --checkpoint-ttl-days "$TM_CHECKPOINT_TTL_DAYS" \
      --lease-ttl-seconds "$TM_PROXY_LEASE_TTL_SECONDS" \
      --entity-timeout-seconds "$TM_ENTITY_TIMEOUT_SECONDS" \
      --cycle-budget-bytes "$TM_PROVIDER_HARD_CAP_BYTES" \
      --soft-byte-stop-bytes "$TM_PROVIDER_SOFT_STOP_BYTES" \
      --request-limit "$TM_PROXY_REQUEST_LIMIT" \
      --retry-limit "$TM_PROXY_RETRY_LIMIT" \
      --parent-request-limit "$TM_PARENT_REQUEST_LIMIT" \
      --parent-retry-limit "$TM_PARENT_RETRY_LIMIT"
    if [ "${TM_CLUB_VALUES_ENABLED:-false}" = "true" ]; then
      python dags/scripts/run_transfermarkt_club_values.py --mode current --report "${TM_CLUB_VALUES_REPORT:-/opt/airflow/logs/transfermarkt-club-values/${TM_SCOPE_ID}-result.json}"
    fi''',
            append_env=True,
            retries=0,
            pool='transfermarkt_proxy',
            pool_slots=1,
            # The proxy permit scheduler also prioritises this traffic class, but
            # Airflow should prefer the daily writer before either task reaches it.
            priority_weight=100,
            max_active_tis_per_dag=1,
            # Derived from the budget canon, never a literal: the task supervises
            # four entity subprocesses whose own timeouts sum to 18000 s (the
            # career entities need 5400 s each at a full 650-attempt budget), plus
            # the scope's ops MERGEs.  A shorter task timeout would SIGKILL a
            # runner mid-crawl and lose its attempt-guard write and evidence.
            # Scopes run strictly serially (max_active_tis_per_dag=1) and runs do
            # not overlap or backfill (max_active_runs=1, catchup=False), so a
            # long worst-case DagRun only delays the next scheduled one.
            do_xcom_push=False,
            # #1389: one TG per run — validate_scope_set reports the aggregate.
            on_failure_callback=None,
        ).expand_kwargs(
            plan_exact_scopes_task.output.map(_child_operator_kwargs),
            # SCRAPER_ARGS supplies a default execution_timeout. The controlled
            # per-child mapping must override it for both current and one-shot.
            strict=False,
        )

        validate_scope_set_task = PythonOperator(
            task_id='validate_scope_set',
            python_callable=_validate_scope_set,
            trigger_rule='all_done',
            on_failure_callback=_scope_set_failure_callback,
        )

        (
            preflight_reader_route_task
            >> plan_exact_scopes_task
            >> run_exact_child_cycle_task
            >> validate_scope_set_task
        )
else:
    raise ValueError(f"Unknown Transfermarkt ingest engine: {_engine!r}")
