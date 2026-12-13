"""
Capology Data Ingestion DAG
============================

Weekly Bronze ingest of Capology player salaries (issue #43).

Architecture mirrors ``dag_ingest_sofascore.py`` / ``dag_ingest_transfermarkt.py``:
a single BashOperator runs the scraper in an isolated subprocess, then
``validate_data`` aggregates row counts and flags CAPOLOGY_FALLBACK soft
exits.

Schedule: weekly, Monday 05:00 UTC (one hour after Transfermarkt).
"""

from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from scrapers.base.dag_env import safe_dag_env
from utils.config import CURRENT_SEASON, DAG_TAGS, LEAGUES, SCHEDULES
from utils.default_args import SCRAPER_ARGS
from utils.ingest_helpers import league_slug as _league_slug
from utils.ingest_helpers import load_result as _load_result


SALARIES_RESULT_TMPL = '/tmp/capology_player_salaries_{slug}_result.json'
PRODUCT_RESULT_TMPL = '/tmp/capology_{entity}_{slug}_result.json'
PRODUCT_ENTITIES = [
    'team_payrolls', 'contract_extensions', 'transfer_window',
]

# Capology covers domestic club leagues only (never INT-World Cup).
SUPPORTED_CAPOLOGY_LEAGUES = (
    'ENG-Premier League',
    'ESP-La Liga',
    'GER-Bundesliga',
    'ITA-Serie A',
    'FRA-Ligue 1',
)
CAPOLOGY_LEAGUES = [
    lg for lg in LEAGUES if lg in SUPPORTED_CAPOLOGY_LEAGUES
] or ['ENG-Premier League']

# Capology ships the whole season (~500 rows) in one response — no smoke
# cap needed; we want the full snapshot on every weekly run.
SALARIES_DAILY_LIMIT: int = None

# MVP currency scope per issue #43. EUR/USD lift is a separate followup.
DEFAULT_CURRENCY: str = 'GBP'

# Per-league soft floor on salary rows: clubs × ~25 players, floored at ~80%.
# 20-club leagues → 400; 18-club (Bundesliga / Ligue 1) → 360.
LEAGUE_ROW_FLOORS = {
    'ENG-Premier League': 400,
    'ESP-La Liga': 400,
    'ITA-Serie A': 400,
    'GER-Bundesliga': 360,
    'FRA-Ligue 1': 360,
}
DEFAULT_ROW_FLOOR = 360


def _active_capology_leagues(context: Dict[str, Any]) -> List[str]:
    params = context.get('params') or {}
    dag_run = context.get('dag_run')
    conf = getattr(dag_run, 'conf', None) or {}
    requested = conf.get('leagues') or params.get('leagues') or CAPOLOGY_LEAGUES
    if isinstance(requested, str):
        requested = [item.strip() for item in requested.split(',') if item.strip()]
    filtered = [lg for lg in requested if lg in SUPPORTED_CAPOLOGY_LEAGUES]
    return filtered or list(CAPOLOGY_LEAGUES)


def validate_data(**context) -> Dict[str, Any]:
    """Aggregate per-league salary & product row counts + flag soft fallbacks."""
    import logging

    logger = logging.getLogger(__name__)
    active_leagues = _active_capology_leagues(context)

    validation = {
        'status': 'success',
        'warnings': [],
        'summary': {
            'salary_rows': 0,
            'unique_players': 0,
            'currency': DEFAULT_CURRENCY,
            'leagues': {},
        },
    }
    files_found = 0
    hard_failures: List[str] = []

    for league in active_leagues:
        slug = _league_slug(league)
        path = SALARIES_RESULT_TMPL.format(slug=slug)
        salaries = _load_result(path, logger)
        if not salaries:
            msg = f"{league}: salaries results file {path} missing"
            validation['warnings'].append(msg)
            hard_failures.append(msg)
            validation['summary']['leagues'][league] = {'salary_rows': 0}
            continue
        files_found += 1

        rows = salaries.get('rows', 0)
        fallback = bool(salaries.get('fallback', False))
        validation['summary']['salary_rows'] += rows
        validation['summary']['unique_players'] += salaries.get(
            'players_with_rows', 0,
        )
        products_summary: Dict[str, Any] = {}
        for entity in PRODUCT_ENTITIES:
            prod_path = PRODUCT_RESULT_TMPL.format(entity=entity, slug=slug)
            prod = _load_result(prod_path, logger)
            if not prod:
                msg = f"{league}: {entity} results file {prod_path} missing"
                validation['warnings'].append(msg)
                hard_failures.append(msg)
                products_summary[entity] = {'rows': 0, 'missing': True}
                continue
            prod_rows = int(prod.get('rows', 0) or 0)
            prod_fallback = bool(prod.get('fallback', False))
            prod_errors = list(prod.get('errors', []) or [])
            products_summary[entity] = {
                'rows': prod_rows,
                'fallback': prod_fallback,
            }
            if prod_errors:
                validation['warnings'].extend(
                    f"{league}/{entity}: {e}" for e in prod_errors
                )
                if not prod_fallback:
                    hard_failures.extend(
                        f"{league}/{entity}: {e}" for e in prod_errors
                    )

        validation['summary']['leagues'][league] = {
            'salary_rows': rows,
            'fallback': fallback,
            'tables': salaries.get('tables', []),
            'products': products_summary,
        }

        errors: List[str] = list(salaries.get('errors', []) or [])
        validation['warnings'].extend(f"{league}: {e}" for e in errors)
        if errors and not fallback:
            hard_failures.extend(f"{league}: {e}" for e in errors)

        floor = LEAGUE_ROW_FLOORS.get(league, DEFAULT_ROW_FLOOR)
        if rows < floor:
            if fallback:
                validation['warnings'].append(
                    f"{league}: player_salaries CAPOLOGY_FALLBACK rows={rows}"
                )
            else:
                msg = f"{league}: low salary row count {rows} < {floor}"
                validation['warnings'].append(msg)
                hard_failures.append(msg)

    if files_found == 0:
        raise AirflowException(
            f"No salaries results files found for any league in {active_leagues}"
        )

    if hard_failures or validation['summary']['salary_rows'] == 0:
        validation['status'] = 'failed'
    elif validation['warnings']:
        validation['status'] = 'partial_success'

    logger.info("Validation: status=%s summary=%s", validation['status'], validation['summary'])
    if validation['warnings']:
        logger.warning("Warnings: %s", validation['warnings'])

    if validation['status'] == 'failed':
        raise AirflowException(f"Validation failed: {validation.get('warnings', [])}")
    return validation


with DAG(
    dag_id='dag_ingest_capology',
    default_args=SCRAPER_ARGS,
    description='Ingest Capology player salaries Bronze (issue #43)',
    schedule=SCHEDULES.get('dag_ingest_capology', '0 5 * * 1'),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(hours=3),
    tags=DAG_TAGS.get(
        'capology',
        ['scraping', 'capology', 'bronze', 'football', 'salaries'],
    ),
    max_active_runs=1,
    # Fan-out is per (league, product); cap concurrent tasks so parallel
    # subprocesses can't burst-request Capology (>5 req/s trips CF).
    max_active_tasks=4,
    params={'leagues': CAPOLOGY_LEAGUES, 'season': CURRENT_SEASON},
    doc_md=f"""
    ## Capology Data Ingestion (Issue #43)

    Weekly Bronze ingest of Capology salary snapshots. MVP currency: GBP.

    ### Architecture

    - One BashOperator per (league, product) runs the scraper in an
      isolated subprocess — fan-out over supported domestic leagues in ``CAPOLOGY_LEAGUES``.
    - ``validate_data`` (PythonOperator, ``trigger_rule='all_success'``)
      summarises per-league row counts across all 4 Capology Bronze tables.

    ### Bronze table
    - ``iceberg.bronze.capology_player_salaries``
      partition: (league, season, currency); write semantics: replace.

    ### Notes
    - Capology ships the entire season roster in one HTML; rate-limit
      ≤10 req/min keeps us below the bursty CF flare threshold.
    - Default currency: {DEFAULT_CURRENCY}; EUR/USD are a followup.
    """,
) as dag:

    salaries_limit_arg = (
        f' --limit {SALARIES_DAILY_LIMIT}' if SALARIES_DAILY_LIMIT else ''
    )

    _TASK_ENV = safe_dag_env({
        'PYTHONPATH': '/opt/airflow:/opt/airflow/dags',
        'PATH': '/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin',
        'HOME': '/home/airflow',
        'CAPOLOGY_SEASON': '{{ dag_run.conf.get("season", params.season) if dag_run and dag_run.conf else params.season }}',
    })

    # Fan-out: one BashOperator per supported domestic (league, product).
    scrape_tasks = []
    for _league in CAPOLOGY_LEAGUES:
        _slug = _league_slug(_league)
        _salaries_result = SALARIES_RESULT_TMPL.format(slug=_slug)
        scrape_tasks.append(BashOperator(
            task_id=f'scrape_player_salaries_{_slug}',
            bash_command=f"""
cd /opt/airflow && \\
rm -f {_salaries_result} && \\
PY="/opt/legacy-scraper-venv/bin/python"
if [ ! -x "$PY" ]; then PY="python3"; fi
"$PY" dags/scripts/run_capology_scraper.py \\
    --entity player_salaries \\
    --league "{_league}" \\
    --season "$CAPOLOGY_SEASON" \\
    --currency {DEFAULT_CURRENCY}{salaries_limit_arg} \\
    --output {_salaries_result}
rc=$?
if [ $rc -eq 2 ]; then
    echo "CAPOLOGY_FALLBACK exit-code 2 — propagating as soft success."
    exit 0
fi
exit $rc
""",
            env=_TASK_ENV,
            append_env=True,
            execution_timeout=timedelta(minutes=30),
        ))
        for _entity in PRODUCT_ENTITIES:
            _result = PRODUCT_RESULT_TMPL.format(entity=_entity, slug=_slug)
            scrape_tasks.append(BashOperator(
                task_id=f'scrape_{_entity}_{_slug}',
                bash_command=f"""
cd /opt/airflow && \\
rm -f {_result} && \\
PY="/opt/legacy-scraper-venv/bin/python"
if [ ! -x "$PY" ]; then PY="python3"; fi
"$PY" dags/scripts/run_capology_scraper.py \\
    --entity {_entity} \\
    --league "{_league}" \\
    --season "$CAPOLOGY_SEASON" \\
    --output {_result}
rc=$?
if [ $rc -eq 2 ]; then
    echo "CAPOLOGY_FALLBACK exit-code 2 — propagating as soft success."
    exit 0
fi
exit $rc
""",
                env=_TASK_ENV,
                append_env=True,
                execution_timeout=timedelta(minutes=30),
            ))

    validate_task = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
        trigger_rule='all_success',
    )

    def _validate_bronze_quality(**ctx) -> None:
        """Trino-level CHECK gate over all 4 bronze.capology_* tables."""
        import logging

        from utils.data_quality import CHECK, run_checks

        logger = logging.getLogger(__name__)
        params = ctx.get('params') or {}
        dag_run = ctx.get('dag_run')
        conf = getattr(dag_run, 'conf', None) or {}
        season_year = int(conf.get('season') or params.get('season') or CURRENT_SEASON)
        season_short = (
            f"{str(season_year)[2:4]}"
            f"{(int(str(season_year)[2:4]) + 1) % 100:02d}"
        )
        active_leagues = _active_capology_leagues(ctx)
        checks = []
        for league in active_leagues:
            slug = _league_slug(league)
            sal_res = _load_result(SALARIES_RESULT_TMPL.format(slug=slug), logger) or {}
            sal_fallback = bool(sal_res.get('fallback', False))
            where = (
                f"league = '{league}' AND season = '{season_short}' "
                f"AND currency = '{DEFAULT_CURRENCY}'"
            )
            checks += [
                CHECK.row_count(
                    'bronze.capology_player_salaries',
                    min_rows=LEAGUE_ROW_FLOORS.get(league, DEFAULT_ROW_FLOOR),
                    where=where,
                    severity='WARNING' if sal_fallback else 'ERROR',
                ),
                CHECK.no_duplicates(
                    'bronze.capology_player_salaries',
                    pk=['league', 'season', 'currency', 'player_slug', 'club_slug'],
                    where=where, severity='ERROR',
                ),
                CHECK.no_nulls(
                    'bronze.capology_player_salaries',
                    cols=['player_slug', 'player_name'],
                    where=where, severity='WARNING',
                ),
                CHECK.freshness(
                    'bronze.capology_player_salaries',
                    ts_col='_ingested_at', max_age_hours=48,
                    where=where,
                    severity='WARNING' if sal_fallback else 'ERROR',
                ),
            ]
            prod_where = f"league = '{league}' AND season = '{season_short}'"
            for entity in PRODUCT_ENTITIES:
                prod_res = _load_result(
                    PRODUCT_RESULT_TMPL.format(entity=entity, slug=slug), logger
                ) or {}
                if prod_res.get('fallback', False):
                    continue
                checks += [
                    CHECK.row_count(
                        f'bronze.capology_{entity}',
                        min_rows=1,
                        where=prod_where,
                        severity='ERROR',
                    ),
                    CHECK.freshness(
                        f'bronze.capology_{entity}',
                        ts_col='_ingested_at',
                        max_age_hours=48,
                        where=prod_where,
                        severity='ERROR',
                    ),
                ]
        report = run_checks(checks, raise_on_error=True)
        logger.info("validate_bronze_quality: %s", report.summary())

    validate_bronze_quality_task = PythonOperator(
        task_id='validate_bronze_quality',
        python_callable=_validate_bronze_quality,
        trigger_rule='all_success',
    )

    # Cascade Bronze→Silver: triggers dag_transform_capology_silver
    # (issue #63) strictly when all scrape + validation tasks succeeded.
    trigger_silver_task = TriggerDagRunOperator(
        task_id='trigger_silver',
        trigger_dag_id='dag_transform_capology_silver',
        wait_for_completion=False,
        reset_dag_run=True,
        trigger_rule='all_success',
    )

    scrape_tasks >> validate_task \
        >> validate_bronze_quality_task >> trigger_silver_task
