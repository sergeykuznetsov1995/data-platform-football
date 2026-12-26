"""SoFIFA v2 Bronze raw-first zero-Trino ingestion DAG (Epic #2868, Wave 2).

Runs paused upon creation until Wave 3.2 bounded canary acceptance and Wave 4.1
schedule approval. Writes all 7 new Bronze tables directly via PyIcebergBronzeWriter
with zero Trino DML and zero soccerdata dependency.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from scrapers.base.dag_env import safe_dag_env
from utils.default_args import WEEKLY_ARGS

logger = logging.getLogger(__name__)

DAG_ID = "dag_ingest_sofifa_v2"
SOFIFA_V2_TABLES = (
    "sofifa_roster",
    "sofifa_league",
    "sofifa_player",
    "sofifa_player_role",
    "sofifa_player_changelog",
    "sofifa_team",
    "sofifa_squad",
)
RESULT_PATH_TEMPLATE = "/tmp/sofifa_v2_{{ run_id | replace(':', '_') | replace('/', '_') }}.json"

RUN_SOFIFA_V2_COMMAND = """
set -euo pipefail
cd /opt/airflow
rm -f "$SOFIFA_V2_OUTPUT"
exec /usr/local/bin/python dags/scripts/run_sofifa_v2_scraper.py \\
    --action "$SOFIFA_V2_ACTION" \\
    --cadence "$SOFIFA_V2_CADENCE" \\
    --roster-mode "$SOFIFA_V2_ROSTER_MODE" \\
    --roster-id "$SOFIFA_V2_ROSTER_ID" \\
    --league-ids "$SOFIFA_V2_LEAGUE_IDS" \\
    --include-changelogs "$SOFIFA_V2_INCLUDE_CHANGELOGS" \\
    --include-player-cards "$SOFIFA_V2_INCLUDE_PLAYER_CARDS" \\
    --verify-parity "$SOFIFA_V2_VERIFY_PARITY" \\
    --run-id "$SOFIFA_V2_RUN_ID" \\
    --output "$SOFIFA_V2_OUTPUT"
"""


def validate_sofifa_v2_receipt(result_path: str, **context: Any) -> Dict[str, Any]:
    """Fail-closed receipt validator for SoFIFA v2 collect/replay/verify-parity runs."""
    try:
        with open(result_path, encoding="utf-8") as handle:
            receipt = json.load(handle)
    except FileNotFoundError as exc:
        raise AirflowException(f"SoFIFA v2 receipt not found: {result_path}") from exc
    except json.JSONDecodeError as exc:
        raise AirflowException(f"Invalid JSON in SoFIFA v2 receipt {result_path}: {exc}") from exc

    if not isinstance(receipt, dict):
        raise AirflowException("SoFIFA v2 receipt must be a JSON object")

    status = receipt.get("status")
    failed = int(receipt.get("failed") or 0)
    errors = list(receipt.get("errors") or [])
    if status not in {"success", "skipped", "dry_run"}:
        raise AirflowException(f"SoFIFA v2 run status={status!r}, errors={errors}")
    if failed > 0 or errors:
        raise AirflowException(f"SoFIFA v2 run reported failed={failed}, errors={errors}")

    if status in {"skipped", "dry_run"}:
        logger.info("SoFIFA v2 receipt status=%s (no-op validation pass)", status)
        return receipt

    action = str(receipt.get("action") or "collect")
    cadence = str(receipt.get("cadence") or "list")
    tables_rows = dict(receipt.get("tables_rows") or {})
    raw_saved = int(receipt.get("raw_saved") or 0)
    committed = int(receipt.get("committed_snapshots") or 0)
    skipped = int(receipt.get("skipped_idempotent_commits") or 0)

    if action == "collect" and raw_saved <= 0 and committed <= 0 and skipped <= 0:
        raise AirflowException("SoFIFA v2 collect saved 0 raw pages and committed 0 batches")

    if action in {"collect", "replay"}:
        if cadence in {"list", "full"}:
            mandatory = ("sofifa_roster", "sofifa_league", "sofifa_player")
        else:
            mandatory = ("sofifa_league", "sofifa_team")
        missing_tables = [t for t in mandatory if int(tables_rows.get(t) or 0) <= 0]
        if missing_tables:
            raise AirflowException(
                f"SoFIFA v2 {action} cadence={cadence} missing rows in mandatory tables: {missing_tables}"
            )

    if receipt.get("verify_parity_requested", True) and not receipt.get("replay_parity_verified"):
        raise AirflowException("SoFIFA v2 receipt is missing verified raw-to-Bronze replay parity")

    logger.info(
        "SoFIFA v2 receipt validated: action=%s cadence=%s raw_saved=%d tables=%s",
        action,
        cadence,
        raw_saved,
        tables_rows,
    )
    return receipt


with DAG(
    dag_id=DAG_ID,
    default_args={**WEEKLY_ARGS, "retries": 0},
    description="SoFIFA v2 raw-first zero-Trino Bronze ingestion (paused until W3.2 canary)",
    schedule="20 5 * * 0",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["scraping", "sofifa", "sofifa_v2", "bronze", "pyiceberg", "raw-first"],
    params={
        "action": Param("collect", enum=["collect", "replay", "verify-parity"]),
        "cadence": Param("list", enum=["list", "deep", "full"]),
        "roster_mode": Param("current", enum=["current", "history", "all"]),
        "roster_id": Param("", type="string"),
        "league_ids": Param("", type="string"),
        "include_changelogs": Param(True, type="boolean"),
        "include_player_cards": Param(False, type="boolean"),
        "verify_parity": Param(True, type="boolean"),
    },
    doc_md="""
    ## SoFIFA v2 Bronze Ingestion (Raw-First, Zero-Trino)

    Collects male-only SoFIFA data (FC 27 current latest roster; 1 final roster
    per historical edition) into 7 new Bronze tables via `PyIcebergBronzeWriter`
    with zero Trino DML and zero `soccerdata` dependency.

    Created paused (`is_paused_upon_creation=True`) pending Wave 3.2 bounded
    canary acceptance and Wave 4.1 schedule approval.
    """,
) as dag:
    run_sofifa_v2_task = BashOperator(
        task_id="run_sofifa_v2",
        bash_command=RUN_SOFIFA_V2_COMMAND,
        env=safe_dag_env(
            {
                "PYTHONPATH": "/opt/airflow:/opt/airflow/dags",
                "PATH": "/usr/local/bin:/usr/bin:/bin:/home/airflow/.local/bin",
                "HOME": "/home/airflow",
                "SOFIFA_V2_ACTION": "{{ params.action }}",
                "SOFIFA_V2_CADENCE": "{{ params.cadence }}",
                "SOFIFA_V2_ROSTER_MODE": "{{ params.roster_mode }}",
                "SOFIFA_V2_ROSTER_ID": "{{ params.roster_id }}",
                "SOFIFA_V2_LEAGUE_IDS": "{{ params.league_ids }}",
                "SOFIFA_V2_INCLUDE_CHANGELOGS": "{{ params.include_changelogs }}",
                "SOFIFA_V2_INCLUDE_PLAYER_CARDS": "{{ params.include_player_cards }}",
                "SOFIFA_V2_VERIFY_PARITY": "{{ params.verify_parity }}",
                "SOFIFA_V2_RUN_ID": "{{ run_id | replace(':', '_') | replace('/', '_') }}",
                "SOFIFA_V2_OUTPUT": RESULT_PATH_TEMPLATE,
            }
        ),
        append_env=True,
        execution_timeout=timedelta(hours=12),
        retries=0,
    )

    validate_receipt_task = PythonOperator(
        task_id="validate_sofifa_v2_receipt",
        python_callable=validate_sofifa_v2_receipt,
        op_kwargs={"result_path": RESULT_PATH_TEMPLATE},
        retries=0,
    )

    run_sofifa_v2_task >> validate_receipt_task
