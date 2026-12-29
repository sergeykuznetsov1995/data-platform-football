"""Инструментирование Trino-клиента FotMob: ``source=`` и слоу-лог (#1284).

Две полосы FotMob получают подпись в очереди Trino и общий слоу-лог (#1284).
Менеджер также связывает каждый запрос физической записи с проверяемым
lease PostgreSQL: потеря замка отменяет активный запрос и запрещает следующий.
Обработанное прерывание убирает stage только до изменения целевой таблицы.

* :class:`FotMobTrinoTableManager` — добавляет в ``connect(...)`` ``source=``
  (и при необходимости ``session_properties``) и пишет в лог одну строку
  ``FotMob slow SQL`` на каждый запрос дольше :data:`FOTMOB_SLOW_SQL_SECONDS`.
* :class:`FotMobIcebergWriter` — писатель bronze, который строит именно такой
  менеджер с подписью ``fotmob:<полоса>:<run_id>``.

Базовые модули ``scrapers/base/trino_manager.py`` и
``scrapers/base/iceberg_writer.py`` опечатаны контрактом WhoScored
(``scrapers/whoscored/runtime_contract.lock``) — их можно импортировать, но
не править, поэтому инструментирование живёт отдельным модулем FotMob.
"""

from __future__ import annotations

import logging
import math
import os
import re
import sys
import threading
import time
from datetime import date, datetime, timezone
from typing import Any, Callable, List, Mapping, Optional, Sequence

import numpy as np
import pandas as pd
import pyarrow as pa

from scrapers.base.iceberg_writer import IcebergWriter
from scrapers.base.pyiceberg_writer import (
    PyIcebergBronzeWriter,
    WriteSpec,
    _normalize_scalar,
)
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.fotmob.writer_lock import WriterLockBusy, WriterLockLost

logger = logging.getLogger(__name__)

# Порог слоу-лога. Медианы тяжёлых функций волны «до» — 6,9-31 с (#1283):
# при пороге 30 с половина вызовов не попала бы в лог вовсе, а после компакции
# не попал бы ни один, и сравнить «до/после» одним инструментом было бы нечем.
FOTMOB_SLOW_SQL_SECONDS = 5.0

# Сколько символов SQL смотреть и сколько оставить в строке лога: длинные
# INSERT'ы волны дают сотни килобайт на запрос, в логе нужен только префикс.
SQL_SCAN_CHARS = 2000
SQL_LOG_CHARS = 400

_HISTORY_RUN_PREFIX = "fotmob-hist-"

# Read timeout HTTP-клиента Trino (#2014): общий координатор под нагрузкой
# отвечает дольше 5 с, и волна падала на первом же медленном ответе. Connect
# остаётся 3 с, ``max_attempts=1`` — тоже: повтор POST клиентом запрещён (#1289).
FOTMOB_TRINO_READ_TIMEOUT_S = 30

# Читающий SQL повторяем при сетевых сбоях и таймаутах (#2014), а также при
# точной диагностированной форме REMOTE_TASK_MISMATCH. Изменяющий SQL не
# повторяем никогда: ответ мог потеряться после фиксации (#1289). Паузы перед
# 2-й и 3-й попытками.
_RETRYABLE_READ_ERRORS = TrinoTableManager._CONNECTION_ERRORS + (
    "Read timed out", "failed to fetch")
_READ_RETRY_BACKOFF = (5, 15)
_sleep = time.sleep

# Допускается только INTERNAL_ERROR с полным диагностированным сообщением и
# синтаксически корректным переменным query_id. Любая другая форма не повторяется.
_REMOTE_TASK_MISMATCH_RE = re.compile(
    r"TrinoQueryError\(type=INTERNAL_ERROR, name=REMOTE_TASK_MISMATCH, "
    r"message=\"Could not communicate with the remote task\. The node may "
    r"have crashed or be under too much load\. This is probably a transient "
    r"issue, so please retry your query in a few minutes\. \(trino:8443\)\", "
    r"query_id=\d{8}_\d{6}_\d{5}_[0-9a-z]+\)"
)

_WHITESPACE_RE = re.compile(r"\s+")
_IN_LIST_RE = re.compile(r"\bIN\s*\(([^()]*)\)", re.IGNORECASE)


def _now_seconds() -> float:
    """Часы слоу-лога (монотонные); отдельной функцией — чтобы их подменяли тесты."""

    return time.perf_counter()


def _is_read_only(sql: str) -> bool:
    """Чтение или план без исполнения; ведущие комментарии не маскируют запись."""

    statement = re.sub(r"\A(?:\s|--[^\n]*(?:\n|$)|/\*.*?\*/)*", "", sql, flags=re.S)
    return bool(re.match(r"(?:SELECT|SHOW|DESCRIBE|DESC|WITH)\b", statement, re.I)
                or re.match(r"EXPLAIN\b(?!\s+ANALYZE\b)", statement, re.I))


def _is_retryable_read_error(exc: Exception) -> bool:
    """Сетевой сбой/таймаут или точная форма REMOTE_TASK_MISMATCH.

    Guarded-путь оборачивает ошибку в ``SQL execution failed:``. Срезается
    только этот префикс в самом начале строки, а не произвольный текст перед ним.
    """

    text = str(exc)
    if "REMOTE_TASK_MISMATCH" not in text:
        return any(msg in text for msg in _RETRYABLE_READ_ERRORS)
    prefix = "SQL execution failed: "
    if text.startswith(prefix):
        text = text[len(prefix):]
    return bool(_REMOTE_TASK_MISMATCH_RE.fullmatch(text))


def fotmob_query_source(run_id: str) -> str:
    """Подпись запросов рана в очереди Trino: полоса и идентификатор рана."""

    lane = "history" if str(run_id).startswith(_HISTORY_RUN_PREFIX) else "current"
    return f"fotmob:{lane}:{run_id}"


def normalize_sql_for_log(sql: object) -> str:
    """Свернуть SQL в одну короткую строку: пробелы схлопнуты, списки — числом."""

    text = _WHITESPACE_RE.sub(" ", str(sql)[:SQL_SCAN_CHARS]).strip()

    def _shrink(match: "re.Match[str]") -> str:
        items = [item for item in match.group(1).split(",") if item.strip()]
        return f"IN (…{len(items)}…)"

    return _IN_LIST_RE.sub(_shrink, text)[:SQL_LOG_CHARS]


class FotMobTrinoTableManager(TrinoTableManager):
    """Базовый менеджер плюс подпись запроса и слоу-лог.

    ``source`` виден в ``system.runtime.queries`` — по нему полосы FotMob
    отделяются друг от друга и от остальных источников. ``wall`` в слоу-логе —
    время вокруг ``_execute``, то есть включает и повтор соединения базового
    клиента при обрыве, а не только исполнение запроса в Trino.
    """

    def __init__(
        self,
        *,
        source: str,
        session_properties: Optional[Mapping[str, str]] = None,
        **kwargs: Any,
    ) -> None:
        kwargs["user"] = "src_fotmob"
        super().__init__(**kwargs)
        source_password = os.environ.get("TRINO_SRC_FOTMOB_PASSWORD")
        if source_password:
            self._password = source_password
            if kwargs.get("port") is None:
                self.port = int(os.environ.get("TRINO_PORT", "8443"))
        self._source = source
        self._session_properties = (
            dict(session_properties) if session_properties else None
        )
        self._write_authority = None
        self._authority_required = False
        self._write_failure = None
        self._stage_state = threading.local()
        self._active_cursor = None
        self._active_cancelled = False

    def cancel_active_query(self) -> bool:
        """Best-effort cancellation for the runner's handled signal interruption."""
        cursor = self._active_cursor
        if cursor is None or self._active_cancelled:
            return False
        self._active_cancelled = True
        try:
            cursor.cancel()
            return True
        except Exception:
            logger.warning("FotMob active query cancellation failed", exc_info=True)
            return False

    def _close_cursor(self, cursor) -> None:
        error_type = sys.exc_info()[0]
        interrupted = error_type is not None
        if self._active_cancelled or (interrupted and not issubclass(error_type, Exception)):
            # Trino cursor.close() is another cancellation RPC. TERM already
            # attempted it and the cancelled connection is reset locally.
            return
        try:
            cursor.close()
        except Exception:
            if not interrupted:
                raise
            logger.warning("FotMob cursor cleanup failed during interruption", exc_info=True)

    def set_write_authority(self, lease_or_none) -> None:
        """Bind the repository's physical-write guard to all SQL in that guard."""
        self._write_authority = lease_or_none or None
        if self._write_authority is not None:
            self._authority_required = True

    def revoke_write_authority(self, error: WriterLockLost) -> None:
        """Latch loss found by the repository boundary, before it unbinds us."""
        self._write_failure = error

    def _check_write_authority(self) -> None:
        if self._write_failure is not None:
            raise self._write_failure
        if self._write_authority is not None:
            try:
                self._write_authority.check()
            except WriterLockLost as exc:
                self._write_failure = exc
                raise

    def _create_connection(self):
        """Соединение базового клиента с добавленным ``source``."""

        from scrapers.base import trino_manager as base

        self._check_write_authority()

        # Internal HTTP retries can replay a POST after a lost response without
        # another lease check. The repository owns uncertain-write reconciliation.
        extra: dict[str, Any] = {"source": self._source, "max_attempts": 1,
                                 "request_timeout": (3, FOTMOB_TRINO_READ_TIMEOUT_S)}
        if self._session_properties:
            extra["session_properties"] = dict(self._session_properties)

        if self._password:
            return base.trino.dbapi.connect(
                host=self.host,
                port=self.port,
                user=self.user,
                catalog=self.catalog,
                http_scheme='https',
                auth=base.trino.auth.BasicAuthentication(self.user, self._password),
                verify=False,  # self-signed certificate
                **extra,
            )
        return base.trino.dbapi.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog,
            **extra,
        )

    def _connect_with_retry(self):
        self._check_write_authority()
        if self._write_authority is None:
            return super()._connect_with_retry()
        from scrapers.base import trino_manager as base

        last_error = None
        for attempt in range(self._CONNECT_RETRIES):
            self._check_write_authority()
            conn = cursor = None
            try:
                conn = self._create_connection()
                self._check_write_authority()
                cursor = conn.cursor()
                self._active_cursor = cursor
                self._active_cancelled = False
                with self._write_authority.watch(self.cancel_active_query):
                    self._check_write_authority()
                    cursor.execute("SELECT 1")
                    cursor.fetchall()
                self._conn = conn
                base.TrinoTableManager._trino_unreachable = False
                return
            except WriterLockLost as exc:
                self._write_failure = exc
                raise
            except Exception as exc:
                self._check_write_authority()
                last_error = exc
                if attempt < self._CONNECT_RETRIES - 1:
                    time.sleep(self._CONNECT_BACKOFF[min(attempt, len(self._CONNECT_BACKOFF) - 1)])
            except BaseException:
                self.cancel_active_query()
                raise
            finally:
                if cursor is not None:
                    self._active_cursor = None
                    self._close_cursor(cursor)
                if conn is not None and conn is not self._conn:
                    conn.close()
        self._check_write_authority()
        base.TrinoTableManager._trino_unreachable = True
        raise base.TrinoError(f"Failed to connect to Trino: {last_error}")

    def _run_with_read_retries(self, sql, attempt_fn):
        """Одна попытка для записи; до трёх для чтения при сбое сети/таймауте
        или REMOTE_TASK_MISMATCH."""

        retryable = _is_read_only(sql)
        with self._conn_lock:
            for attempt in range(len(_READ_RETRY_BACKOFF) + 1):
                if attempt:
                    self._check_write_authority()
                try:
                    return attempt_fn()
                except WriterLockLost:
                    raise
                except Exception as exc:
                    if (not retryable or attempt == len(_READ_RETRY_BACKOFF)
                            or not _is_retryable_read_error(exc)):
                        raise
                    pause = _READ_RETRY_BACKOFF[attempt]
                    logger.warning("FotMob read SQL retry: attempt=%d pause=%ds sql=%s",
                                   attempt + 2, pause, normalize_sql_for_log(sql)[:80])
                    self._reset_connection()
                    _sleep(pause)

    def _execute_guarded(self, sql, fetch, params, *, replay_safe: bool = True):
        from scrapers.base import trino_manager as base

        self._check_write_authority()
        cursor = self.connection.cursor()
        self._active_cursor = cursor
        self._active_cancelled = False
        try:
            with self._write_authority.watch(self.cancel_active_query):
                self._check_write_authority()
                cursor.execute(sql, params) if params else cursor.execute(sql)
                rows = cursor.fetchall()
            return rows if fetch else None
        except WriterLockLost as exc:
            self._write_failure = exc
            raise
        except Exception as exc:
            self._check_write_authority()
            if not replay_safe and any(
                msg in str(exc) for msg in self._CONNECTION_ERRORS
            ):
                try:
                    self._reset_connection()
                except Exception:
                    logger.warning(
                        "Connection reset failed after ambiguous write failure",
                        exc_info=True,
                    )
                raise base.TrinoAmbiguousWriteError(
                    f"Connection lost while executing SQL; the write "
                    f"may have committed and must not be replayed: {exc}"
                ) from exc
            raise base.TrinoError(f"SQL execution failed: {exc}") from exc
        except BaseException:
            # Handled TERM/KeyboardInterrupt can be followed by an
            # interrupted-manifest write under a fresh intact lease.
            self.cancel_active_query()
            self._reset_connection()
            raise
        finally:
            self._active_cursor = None
            self._close_cursor(cursor)

    def insert_dataframe_atomic(self, schema, table, df, *args, **kwargs):
        """Extend the sealed base's stage lifecycle to handled interruptions.

        A target statement may have committed even when fetching its response
        failed. Its recovery stage must therefore survive every such failure.
        SIGKILL never enters this handler; separate stale-stage cleanup owns it.
        """
        previous = getattr(self._stage_state, "current", None)
        state = {"target": f"{self.catalog}.{schema}.{table}", "stages": set(),
                 "target_started": False}
        self._stage_state.current = state
        try:
            return super().insert_dataframe_atomic(schema, table, df, *args, **kwargs)
        except BaseException:
            if not state["target_started"]:
                for qualified_stage in tuple(state["stages"]):
                    try:
                        self._check_write_authority()
                        self.drop_table(schema, qualified_stage.rsplit(".", 1)[1], if_exists=True)
                    except WriterLockLost:
                        # Losing the lease forbids even a seemingly harmless DROP.
                        break
                    except Exception:
                        logger.warning("FotMob interrupted stage cleanup failed: %s",
                                       qualified_stage, exc_info=True)
            raise
        finally:
            self._stage_state.current = previous

    def _execute(
        self,
        sql: str,
        fetch: bool = False,
        params: Optional[tuple] = None,
        *,
        replay_safe: bool = True,
    ) -> Optional[List[Any]]:
        started = _now_seconds()
        try:
            self._check_write_authority()
            if self._authority_required and self._write_authority is None:
                # Fail closed for unknown statements.
                if not _is_read_only(sql):
                    raise WriterLockBusy("FotMob mutation requires an active writer lease")
            state = getattr(self._stage_state, "current", None)
            drop = None
            if state is not None:
                create = re.match(r"\s*CREATE TABLE ([\w.]+__stg_[\w]+)\b", sql, re.I)
                if create:
                    state["stages"].add(create.group(1))
                mutation = re.match(r"\s*(?:DELETE FROM|INSERT INTO|MERGE INTO) ([\w.]+)\b", sql, re.I)
                if mutation and mutation.group(1) == state["target"]:
                    state["target_started"] = True
                drop = re.match(r"\s*DROP TABLE(?: IF EXISTS)? ([\w.]+)\b", sql, re.I)
            if self._write_authority is None:
                result = self._run_with_read_retries(
                    sql, lambda: super(FotMobTrinoTableManager, self)._execute(
                        sql, fetch=fetch, params=params,
                        **({"replay_safe": False} if not replay_safe else {})))
            else:
                result = self._run_with_read_retries(
                    sql, lambda: self._execute_guarded(
                        sql, fetch, params,
                        **({"replay_safe": False} if not replay_safe else {})))
            if state is not None and drop:
                state["stages"].discard(drop.group(1))
            return result
        finally:
            elapsed = _now_seconds() - started
            if elapsed >= FOTMOB_SLOW_SQL_SECONDS:
                logger.warning(
                    "FotMob slow SQL: wall=%.1fs source=%s sql=%s",
                    elapsed,
                    self._source,
                    normalize_sql_for_log(sql),
                )


_TRINO_TYPE_TO_ARROW: dict[str, pa.DataType] = {
    "varchar": pa.string(),
    "bigint": pa.int64(),
    "integer": pa.int32(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp(6)": pa.timestamp("us"),
}


def _schema_from_specs(specs: Sequence[tuple[str, str]]) -> pa.Schema:
    return pa.schema(
        [pa.field(name, _TRINO_TYPE_TO_ARROW[typ], nullable=True) for name, typ in specs]
    )


# Canonical schemas for all 22 FotMob Bronze tables (18 serving tables matching
# tests/fixtures/bronze_schemas.json 1:1 for FotMob Silver v2 #2694, plus
# fotmob_ingest_manifest, fotmob_competition_scope_observations,
# fotmob_field_inventory, and fotmob_c1_inputs).
FOTMOB_TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "fotmob_competition_season_history": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "varchar"),
        ("discovered_at", "timestamp(6)"),
        ("discovery_run_id", "varchar"),
        ("history_season_label", "varchar"),
        ("runner_up_id", "bigint"),
        ("runner_up_name", "varchar"),
        ("season_history_json", "varchar"),
        ("winner_id", "bigint"),
        ("winner_name", "varchar"),
    )),
    "fotmob_competition_seasons": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "varchar"),
        ("discovered_at", "timestamp(6)"),
        ("discovery_run_id", "varchar"),
        ("is_latest", "boolean"),
        ("is_selected", "boolean"),
        ("runner_up_id", "bigint"),
        ("runner_up_name", "varchar"),
        ("season_history_json", "varchar"),
        ("source_order", "bigint"),
        ("source_season_key", "varchar"),
        ("source_slug", "varchar"),
        ("stat_link_json", "varchar"),
        ("winner_id", "bigint"),
        ("winner_name", "varchar"),
    )),
    "fotmob_competitions": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("age_group", "varchar"),
        ("competition_id", "varchar"),
        ("competition_type", "varchar"),
        ("conflict_fields_json", "varchar"),
        ("country_code", "varchar"),
        ("country_name", "varchar"),
        ("discovery_date", "varchar"),
        ("discovery_run_id", "varchar"),
        ("gender", "varchar"),
        ("has_catalog_conflict", "boolean"),
        ("is_tombstoned", "boolean"),
        ("name", "varchar"),
        ("page_url", "varchar"),
        ("presentation_slug", "varchar"),
        ("scope_decision", "varchar"),
        ("scope_policy_rule", "varchar"),
        ("scope_reason", "varchar"),
        ("source_paths", "varchar"),
        ("source_slug", "varchar"),
        ("tombstone_reason", "varchar"),
    )),
    "fotmob_heatmap_assets": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("canonical_url", "varchar"),
        ("circle_count", "bigint"),
        ("competition_id", "bigint"),
        ("content_hash", "varchar"),
        ("coordinate_system", "varchar"),
        ("heatmap_url", "varchar"),
        ("height", "double"),
        ("http_last_modified", "varchar"),
        ("match_id", "bigint"),
        ("min_x", "double"),
        ("min_y", "double"),
        ("observed_at", "varchar"),
        ("orientation", "varchar"),
        ("outcome", "varchar"),
        ("player_count", "bigint"),
        ("radius_semantics", "varchar"),
        ("raw_uri", "varchar"),
        ("source_last_modified", "varchar"),
        ("source_season_key", "varchar"),
        ("target_key", "varchar"),
        ("view_box", "varchar"),
        ("width", "double"),
    )),
    "fotmob_heatmap_player_identities": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("asset_content_hash", "varchar"),
        ("candidate_count", "integer"),
        ("candidate_fotmob_player_ids_json", "varchar"),
        ("competition_id", "bigint"),
        ("fotmob_player_id", "bigint"),
        ("heatmap_batch_id", "varchar"),
        ("identity_basis", "varchar"),
        ("identity_status", "varchar"),
        ("match_id", "bigint"),
        ("match_status", "varchar"),
        ("parent_content_hash", "varchar"),
        ("parent_raw_uri", "varchar"),
        ("player_key", "varchar"),
        ("player_key_suffix", "bigint"),
        ("resolver_version", "varchar"),
        ("source_season_key", "varchar"),
    )),
    "fotmob_heatmap_points": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("asset_content_hash", "varchar"),
        ("competition_id", "bigint"),
        ("coordinate_system", "varchar"),
        ("cx", "double"),
        ("cy", "double"),
        ("match_id", "bigint"),
        ("player_id", "bigint"),
        ("player_key", "varchar"),
        ("point_index", "bigint"),
        ("r", "double"),
        ("source_season_key", "varchar"),
        ("view_box", "varchar"),
    )),
    "fotmob_leaderboard_categories": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("category", "varchar"),
        ("competition_id", "varchar"),
        ("fetch_all_url", "varchar"),
        ("header", "varchar"),
        ("localized_title_id", "varchar"),
        ("name", "varchar"),
        ("participant_type", "varchar"),
        ("preview_count", "bigint"),
        ("source_order", "bigint"),
        ("source_season_key", "varchar"),
    )),
    "fotmob_leaderboards": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "bigint"),
        ("country_code", "varchar"),
        ("matches_played", "bigint"),
        ("minutes_played", "bigint"),
        ("participant_id", "bigint"),
        ("participant_name", "varchar"),
        ("participant_type", "varchar"),
        ("rank", "bigint"),
        ("scope_stage_id", "varchar"),
        ("source_item_index", "bigint"),
        ("source_season_key", "varchar"),
        ("stat_category_group", "varchar"),
        ("stat_category_header", "varchar"),
        ("stat_name", "varchar"),
        ("stat_value", "double"),
        ("stat_value_count", "bigint"),
        ("sub_stat_value", "double"),
        ("team_color", "varchar"),
        ("team_id", "bigint"),
        ("team_name", "varchar"),
        ("top_list_index", "bigint"),
    )),
    "fotmob_match_payloads": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("available_sections_json", "varchar"),
        ("away_team_id", "bigint"),
        ("competition_id", "varchar"),
        ("expected_sections_json", "varchar"),
        ("h2h_json", "varchar"),
        ("home_team_id", "bigint"),
        ("lineup_json", "varchar"),
        ("match_facts_json", "varchar"),
        ("match_id", "bigint"),
        ("missing_expected_sections_json", "varchar"),
        ("momentum_json", "varchar"),
        ("page_url", "varchar"),
        ("payload_json", "varchar"),
        ("player_stats_json", "varchar"),
        ("shotmap_json", "varchar"),
        ("source_season_key", "varchar"),
        ("stats_json", "varchar"),
        ("utc_time", "varchar"),
    )),
    "fotmob_matches": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("awarded", "boolean"),
        ("away_score", "bigint"),
        ("away_team_id", "bigint"),
        ("away_team_name", "varchar"),
        ("away_team_short_name", "varchar"),
        ("cancelled", "boolean"),
        ("competition_id", "bigint"),
        ("finished", "boolean"),
        ("group_name", "varchar"),
        ("home_score", "bigint"),
        ("home_team_id", "bigint"),
        ("home_team_name", "varchar"),
        ("home_team_short_name", "varchar"),
        ("match_id", "bigint"),
        ("page_url", "varchar"),
        ("postponed", "varchar"),
        ("round_id", "varchar"),
        ("round_name", "varchar"),
        ("scope_stage_id", "varchar"),
        ("score_text", "varchar"),
        ("source_path", "varchar"),
        ("source_season_key", "varchar"),
        ("stage_id", "varchar"),
        ("started", "boolean"),
        ("status_reason_long", "varchar"),
        ("status_reason_long_key", "varchar"),
        ("status_reason_short", "varchar"),
        ("status_reason_short_key", "varchar"),
        ("timezone", "varchar"),
        ("utc_time", "varchar"),
    )),
    "fotmob_player_snapshots": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("birth_date", "varchar"),
        ("career_history_json", "varchar"),
        ("coach_stats_json", "varchar"),
        ("contract_end", "varchar"),
        ("first_season_stats_json", "varchar"),
        ("gender", "varchar"),
        ("injury_information_json", "varchar"),
        ("is_captain", "boolean"),
        ("is_coach", "boolean"),
        ("main_league_id", "bigint"),
        ("main_league_name", "varchar"),
        ("market_values_json", "varchar"),
        ("meta_json", "varchar"),
        ("name", "varchar"),
        ("next_match_json", "varchar"),
        ("observed_at", "timestamp(6)"),
        ("payload_json", "varchar"),
        ("player_id", "varchar"),
        ("player_information_json", "varchar"),
        ("position_description", "varchar"),
        ("primary_team_id", "bigint"),
        ("primary_team_name", "varchar"),
        ("recent_matches_json", "varchar"),
        ("snapshot_date", "varchar"),
        ("stat_seasons_json", "varchar"),
        ("traits_json", "varchar"),
        ("trophies_json", "varchar"),
    )),
    "fotmob_playoff_brackets": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("aggregate_away_score", "bigint"),
        ("aggregate_home_score", "bigint"),
        ("aggregate_loser_team_id", "bigint"),
        ("aggregate_winner_team_id", "bigint"),
        ("away_score", "bigint"),
        ("away_team_id", "bigint"),
        ("away_team_name", "varchar"),
        ("away_team_short_name", "varchar"),
        ("best_of", "bigint"),
        ("competition_id", "bigint"),
        ("draw_order", "bigint"),
        ("home_score", "bigint"),
        ("home_team_id", "bigint"),
        ("home_team_name", "varchar"),
        ("home_team_short_name", "varchar"),
        ("match_ids", "varchar"),
        ("participant_count", "bigint"),
        ("round_kind", "varchar"),
        ("scope_stage_id", "varchar"),
        ("source_path", "varchar"),
        ("source_season_key", "varchar"),
        ("source_stage_id", "varchar"),
        ("stage_id", "varchar"),
        ("tbd_away", "boolean"),
        ("tbd_home", "boolean"),
        ("winner_team_id", "bigint"),
    )),
    "fotmob_season_stages": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "bigint"),
        ("is_active", "boolean"),
        ("legend", "varchar"),
        ("localized_key", "varchar"),
        ("page_url", "varchar"),
        ("participant_count", "double"),
        ("relative_path", "varchar"),
        ("scope_stage_id", "varchar"),
        ("source_order", "bigint"),
        ("source_path", "varchar"),
        ("source_season_key", "varchar"),
        ("source_stage_id", "bigint"),
        ("stage_id", "varchar"),
        ("stage_name", "varchar"),
        ("stage_type", "varchar"),
        ("template_id", "bigint"),
        ("tournament_id", "bigint"),
    )),
    "fotmob_season_teams": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "bigint"),
        ("scope_stage_id", "varchar"),
        ("source_paths", "varchar"),
        ("source_season_key", "varchar"),
        ("team_id", "bigint"),
        ("team_name", "varchar"),
        ("team_name_variants", "varchar"),
        ("team_short_name", "varchar"),
        ("team_short_name_variants", "varchar"),
    )),
    "fotmob_squad_snapshots": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("country_code", "varchar"),
        ("date_of_birth", "varchar"),
        ("height_cm", "double"),
        ("member_id", "varchar"),
        ("member_index", "bigint"),
        ("member_json", "varchar"),
        ("member_name", "varchar"),
        ("member_type", "varchar"),
        ("observed_at", "timestamp(6)"),
        ("position", "varchar"),
        ("position_description_json", "varchar"),
        ("section", "varchar"),
        ("section_index", "bigint"),
        ("shirt_number", "double"),
        ("snapshot_date", "varchar"),
        ("team_id", "varchar"),
    )),
    "fotmob_standings": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "bigint"),
        ("deduction", "varchar"),
        ("draws", "bigint"),
        ("form", "varchar"),
        ("goal_difference", "bigint"),
        ("goals_against", "bigint"),
        ("goals_for", "bigint"),
        ("losses", "bigint"),
        ("ongoing", "varchar"),
        ("played", "bigint"),
        ("points", "bigint"),
        ("position", "bigint"),
        ("qualification_color", "varchar"),
        ("qualification_key", "varchar"),
        ("qualification_title", "varchar"),
        ("scope_stage_id", "varchar"),
        ("source_path", "varchar"),
        ("source_season_key", "varchar"),
        ("table_id", "bigint"),
        ("table_name", "varchar"),
        ("table_type", "varchar"),
        ("team_id", "bigint"),
        ("team_name", "varchar"),
        ("team_page_url", "varchar"),
        ("team_short_name", "varchar"),
        ("wins", "bigint"),
    )),
    "fotmob_team_snapshots": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("country_code", "varchar"),
        ("details_json", "varchar"),
        ("history_json", "varchar"),
        ("observed_at", "timestamp(6)"),
        ("overview_json", "varchar"),
        ("page_url", "varchar"),
        ("snapshot_date", "varchar"),
        ("team_id", "varchar"),
        ("team_name", "varchar"),
        ("venue_capacity", "varchar"),
        ("venue_city", "varchar"),
        ("venue_name", "varchar"),
    )),
    "fotmob_transfer_events": _schema_from_specs((
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
        ("_observed_at", "timestamp(6)"),
        ("_parser_version", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_raw_uri", "varchar"),
        ("_source", "varchar"),
        ("_target_batch_id", "varchar"),
        ("competition_id", "varchar"),
        ("event_year", "bigint"),
        ("fee_text", "varchar"),
        ("fee_value", "double"),
        ("from_club", "varchar"),
        ("from_club_full_name", "varchar"),
        ("from_club_id", "bigint"),
        ("localized_fee_text", "varchar"),
        ("market_value", "double"),
        ("on_loan", "boolean"),
        ("player_id", "bigint"),
        ("player_name", "varchar"),
        ("position_key", "varchar"),
        ("position_label", "varchar"),
        ("source_item_index", "bigint"),
        ("source_page", "bigint"),
        ("to_club", "varchar"),
        ("to_club_full_name", "varchar"),
        ("to_club_id", "bigint"),
        ("transfer_date", "varchar"),
        ("transfer_event_id", "varchar"),
        ("transfer_type_key", "varchar"),
        ("transfer_type_text", "varchar"),
    )),
    "fotmob_ingest_manifest": _schema_from_specs((
        ("run_id", "varchar"),
        ("target_type", "varchar"),
        ("target_key", "varchar"),
        ("competition_id", "varchar"),
        ("source_season_key", "varchar"),
        ("stage_id", "varchar"),
        ("entity_id", "varchar"),
        ("batch_id", "varchar"),
        ("content_hash", "varchar"),
        ("observation_id", "varchar"),
        ("raw_uri", "varchar"),
        ("parser_version", "varchar"),
        ("status", "varchar"),
        ("fetch_outcome", "varchar"),
        ("http_status", "integer"),
        ("attempts", "integer"),
        ("retries", "integer"),
        ("cache_hit", "boolean"),
        ("stale", "boolean"),
        ("fetched_at", "timestamp(6)"),
        ("completed_at", "timestamp(6)"),
        ("retry_after", "timestamp(6)"),
        ("direct_bytes", "bigint"),
        ("proxy_bytes", "bigint"),
        ("encoded_bytes", "bigint"),
        ("decoded_bytes", "bigint"),
        ("expected_counts_json", "varchar"),
        ("actual_counts_json", "varchar"),
        ("capabilities_json", "varchar"),
        ("exclusions_json", "varchar"),
        ("unknown_paths_json", "varchar"),
        ("error_code", "varchar"),
        ("error", "varchar"),
        ("_source", "varchar"),
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
    )),
    "fotmob_competition_scope_observations": _schema_from_specs((
        ("competition_id", "varchar"),
        ("catalog_name", "varchar"),
        ("profile_name", "varchar"),
        ("source_gender", "varchar"),
        ("source_age_group", "varchar"),
        ("source_type", "varchar"),
        ("probe_status", "varchar"),
        ("decision", "varchar"),
        ("reason", "varchar"),
        ("policy_rule", "varchar"),
        ("classifier_version", "varchar"),
        ("profile_target_key", "varchar"),
        ("profile_content_hash", "varchar"),
        ("catalog_fingerprint", "varchar"),
        ("authoritative_miss_count", "integer"),
        ("probe_attempt_count", "integer"),
        ("next_probe_at", "timestamp(6)"),
        ("observed_at", "timestamp(6)"),
        ("discovery_run_id", "varchar"),
        ("_target_batch_id", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_parser_version", "varchar"),
        ("_raw_uri", "varchar"),
        ("_observed_at", "timestamp(6)"),
        ("_source", "varchar"),
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
    )),
    "fotmob_field_inventory": _schema_from_specs((
        ("target_type", "varchar"),
        ("competition_id", "varchar"),
        ("source_season_key", "varchar"),
        ("json_path", "varchar"),
        ("disposition", "varchar"),
        ("_target_batch_id", "varchar"),
        ("_payload_sha256", "varchar"),
        ("_parser_version", "varchar"),
        ("_raw_uri", "varchar"),
        ("_observed_at", "timestamp(6)"),
        ("_source", "varchar"),
        ("_entity_type", "varchar"),
        ("_ingested_at", "timestamp(6)"),
    )),
    "fotmob_c1_inputs": _schema_from_specs((
        ("deadline_day", "date"),
        ("competition_id", "varchar"),
        ("source_season_key", "varchar"),
        ("match_id", "varchar"),
        ("kind", "varchar"),
        ("deadline", "timestamp(6)"),
        ("first_ingested", "timestamp(6)"),
        ("na_runs", "bigint"),
        ("na_spread_s", "bigint"),
        ("success_count", "bigint"),
        ("first_ft", "timestamp(6)"),
        ("saw_unfinished", "bigint"),
        ("generation", "varchar"),
        ("complete", "boolean"),
        ("checkpoint_json", "varchar"),
        ("published_at", "timestamp(6)"),
    )),
}


def iceberg_arrow_to_trino_types(arrow_schema: pa.Schema) -> dict[str, str]:
    """Map an Iceberg Arrow schema to Trino type names for row_identity."""
    result: dict[str, str] = {}
    for field in arrow_schema:
        pa_type = field.type
        if pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
            result[field.name] = "VARCHAR"
        elif pa.types.is_int32(pa_type):
            result[field.name] = "INTEGER"
        elif pa.types.is_integer(pa_type):
            result[field.name] = "BIGINT"
        elif pa.types.is_float32(pa_type):
            result[field.name] = "REAL"
        elif pa.types.is_floating(pa_type):
            result[field.name] = "DOUBLE"
        elif pa.types.is_boolean(pa_type):
            result[field.name] = "BOOLEAN"
        elif pa.types.is_date(pa_type):
            result[field.name] = "DATE"
        elif pa.types.is_timestamp(pa_type):
            result[field.name] = (
                "TIMESTAMP(6) WITH TIME ZONE"
                if pa_type.tz is not None
                else "TIMESTAMP(6)"
            )
        elif pa.types.is_binary(pa_type) or pa.types.is_large_binary(pa_type):
            result[field.name] = "VARBINARY"
        else:
            result[field.name] = "VARCHAR"
    return result


def _is_null_like(value: Any) -> bool:
    if value is None or value is pd.NaT or value is pd.NA:
        return True
    if isinstance(value, (float, np.floating)) and math.isnan(float(value)):
        return True
    return False


def _sanitize_arrow_type(arrow_type: pa.DataType) -> pa.DataType:
    if pa.types.is_null(arrow_type) or pa.types.is_large_string(arrow_type):
        return pa.string()
    if pa.types.is_large_binary(arrow_type):
        return pa.binary()
    if pa.types.is_int32(arrow_type):
        return pa.int32()
    if pa.types.is_integer(arrow_type):
        return pa.int64()
    if pa.types.is_float32(arrow_type):
        return pa.float32()
    if pa.types.is_floating(arrow_type):
        return pa.float64()
    if pa.types.is_timestamp(arrow_type):
        return pa.timestamp("us", tz=arrow_type.tz)
    if pa.types.is_date(arrow_type):
        return pa.date32()
    if pa.types.is_boolean(arrow_type):
        return pa.bool_()
    if pa.types.is_string(arrow_type):
        return pa.string()
    if pa.types.is_binary(arrow_type):
        return pa.binary()
    return arrow_type


def _sanitize_arrow_schema_for_iceberg(arrow_schema: pa.Schema) -> pa.Schema:
    return pa.schema(
        [
            pa.field(field.name, _sanitize_arrow_type(field.type), nullable=True)
            for field in arrow_schema
        ]
    )


def _coerce_value_for_arrow_type(value: Any, target_type: pa.DataType) -> Any:
    if _is_null_like(value):
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if pa.types.is_timestamp(target_type):
        if hasattr(value, "to_pydatetime"):
            value = value.to_pydatetime()
        if isinstance(value, datetime) and target_type.tz is None and value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if pa.types.is_date(target_type):
        if hasattr(value, "to_pydatetime"):
            return value.to_pydatetime().date()
        if isinstance(value, datetime):
            return value.date()
        return value
    if pa.types.is_integer(target_type):
        if isinstance(value, bool):
            return value
        if isinstance(value, float):
            if math.isfinite(value) and value.is_integer():
                return int(value)
            raise TypeError(f"Expected integer value, got non-integral float {value!r}")
        if isinstance(value, str):
            text = value.strip()
            if text.endswith(".0") and text[:-2].lstrip("-").isdigit():
                return int(text[:-2])
        return value
    if pa.types.is_floating(target_type):
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str) and value.strip():
            return float(value.strip())
        return value
    if pa.types.is_string(target_type) or pa.types.is_large_string(target_type):
        return str(value)
    return value


def coerce_rows_for_arrow_schema(
    rows: Sequence[Mapping[str, Any]],
    target_schema: pa.Schema,
) -> list[dict[str, Any]]:
    field_types = {field.name: field.type for field in target_schema}
    normalized: list[dict[str, Any]] = []
    for raw in rows:
        row: dict[str, Any] = {}
        for col, val in raw.items():
            target_type = field_types.get(col)
            if target_type is not None:
                row[col] = _coerce_value_for_arrow_type(val, target_type)
            else:
                row[col] = None if _is_null_like(val) else val
        normalized.append(row)
    return normalized


def _group_rows_by_scope(
    rows: Sequence[dict[str, Any]],
    scope_cols: Sequence[str],
    target_schema: pa.Schema,
) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    if not scope_cols:
        return [({}, list(rows))]
    field_types = {field.name: field.type for field in target_schema}
    grouped: dict[tuple[Any, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    ordered_keys: list[tuple[Any, ...]] = []
    for row in rows:
        scope_map: dict[str, Any] = {}
        key_parts: list[Any] = []
        for col in scope_cols:
            if col not in field_types:
                raise ValueError(f"Scope column {col!r} is missing from target schema")
            coerced = _coerce_value_for_arrow_type(row.get(col), field_types[col])
            if coerced is None:
                raise ValueError(f"Scope column {col!r} must not be null/NaN")
            scope_map[col] = coerced
            key_parts.append(_normalize_scalar(coerced))
        scope_key = tuple(key_parts)
        if scope_key not in grouped:
            ordered_keys.append(scope_key)
            grouped[scope_key] = (scope_map, [])
        grouped[scope_key][1].append(row)
    return [grouped[key] for key in ordered_keys]


_BATCH_DELETE_FILTER_RE = re.compile(
    r"\A\s*_target_batch_id\s+IN\s*\((.+)\)\s*\Z",
    re.DOTALL,
)
_SQL_QUOTED_STRING_RE = re.compile(r"'(?:''|[^'])*'")


def _parse_target_batch_delete_filter(delete_filter: str) -> tuple[str, ...]:
    match = _BATCH_DELETE_FILTER_RE.fullmatch(delete_filter)
    if match is None:
        raise ValueError(
            f"FotMob PyIceberg writer supports only _target_batch_id IN (...) "
            f"delete_filter, got {delete_filter!r}"
        )
    inner = match.group(1)
    literals = _SQL_QUOTED_STRING_RE.findall(inner)
    remainder = _SQL_QUOTED_STRING_RE.sub("", inner).replace(",", "").strip()
    if not literals or remainder:
        raise ValueError(f"Malformed _target_batch_id delete_filter: {delete_filter!r}")
    return tuple(
        dict.fromkeys(token[1:-1].replace("''", "'") for token in literals)
    )


def ensure_fotmob_pyiceberg_table(
    pywriter: PyIcebergBronzeWriter,
    database: str,
    table: str,
    *,
    incoming_schema: pa.Schema | None = None,
    partition_cols: Sequence[str] = (),
):
    """Create or evolve a FotMob Bronze table in PyIceberg with canonical types."""
    from pyiceberg.exceptions import CommitFailedException, NoSuchTableError

    canonical = FOTMOB_TABLE_SCHEMAS.get(table)
    sanitized_incoming = (
        _sanitize_arrow_schema_for_iceberg(incoming_schema)
        if incoming_schema is not None
        else None
    )
    if canonical is not None:
        fields = list(canonical)
        known = {field.name.lower() for field in fields}
        if sanitized_incoming is not None:
            for field in sanitized_incoming:
                if field.name.lower() not in known:
                    fields.append(field)
                    known.add(field.name.lower())
        desired_schema = pa.schema(fields)
    elif sanitized_incoming is not None:
        desired_schema = sanitized_incoming
    else:
        raise ValueError(f"No canonical or incoming schema for {database}.{table}")

    try:
        target = pywriter.load_table(database, table)
    except NoSuchTableError:
        pywriter.ensure_table(
            database,
            table,
            desired_schema,
            partition_columns=tuple(partition_cols),
        )
        target = pywriter.load_table(database, table)

    for attempt in range(pywriter._max_commit_retries):
        existing_cols = {field.name.lower() for field in target.schema().fields}
        missing_fields = [
            field for field in desired_schema if field.name.lower() not in existing_cols
        ]
        if not missing_fields:
            return target
        try:
            with target.update_schema() as update:
                for field in missing_fields:
                    iceberg_field = PyIcebergBronzeWriter._arrow_schema_to_iceberg(
                        pa.schema([field])
                    ).fields[0]
                    update.add_column(
                        field.name,
                        iceberg_field.field_type,
                        required=False,
                    )
            return pywriter.load_table(database, table)
        except CommitFailedException:
            if attempt >= pywriter._max_commit_retries - 1:
                raise
            target = pywriter.load_table(database, table)
    return target


class FotMobIcebergWriter(IcebergWriter):
    """Zero-Trino FotMob Bronze writer backed directly by PyIcebergBronzeWriter."""

    def __init__(
        self,
        *,
        run_id: str,
        pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
        catalog_factory: Optional[Callable[[], Any]] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.run_id = run_id
        self.source = fotmob_query_source(run_id)
        self._pyiceberg_writer = pyiceberg_writer
        self._catalog_factory = catalog_factory
        self._write_authority = None
        self._authority_required = False
        self._write_failure: Optional[WriterLockLost] = None
        self._mutation_epoch: int = 0

    def _get_trino_manager(self):
        raise RuntimeError(
            "FotMobIcebergWriter is Zero-Trino and does not use TrinoTableManager"
        )

    def _get_pyiceberg_writer(self) -> PyIcebergBronzeWriter:
        if self._pyiceberg_writer is None:
            self._pyiceberg_writer = PyIcebergBronzeWriter(
                catalog_factory=self._catalog_factory,
                catalog_name="fotmob_pyiceberg_writer",
            )
        return self._pyiceberg_writer

    def set_write_authority(self, lease_or_none: Any) -> None:
        """Bind the repository's PostgreSQL writer lease to PyIceberg commits."""
        self._write_authority = lease_or_none or None
        if self._write_authority is not None:
            self._authority_required = True

    def revoke_write_authority(self, error: WriterLockLost) -> None:
        """Irrevocably latch a lease loss observed at the repository boundary."""
        self._write_failure = error

    def check_write_authority(self, *, mutation: bool = False) -> None:
        if self._write_failure is not None:
            raise self._write_failure
        if self._write_authority is not None:
            try:
                self._write_authority.check()
            except WriterLockLost as exc:
                self._write_failure = exc
                raise
        elif mutation and self._authority_required:
            raise WriterLockBusy("FotMob mutation requires an active writer lease")

    def table_exists(self, database: str, table: str) -> bool:
        from pyiceberg.exceptions import NoSuchTableError

        self.check_write_authority(mutation=False)
        pywriter = self._get_pyiceberg_writer()
        try:
            pywriter.load_table(database, table)
            return True
        except NoSuchTableError:
            return False
        finally:
            self.check_write_authority(mutation=False)

    def ensure_table_schema(
        self,
        database: str,
        table: str,
        *,
        partition_cols: Sequence[str] = (),
        incoming_schema: pa.Schema | None = None,
    ):
        self.check_write_authority(mutation=True)
        target = ensure_fotmob_pyiceberg_table(
            self._get_pyiceberg_writer(),
            database,
            table,
            incoming_schema=incoming_schema,
            partition_cols=partition_cols,
        )
        self._mutation_epoch += 1
        self.check_write_authority(mutation=True)
        return target

    def write_dataframe(
        self,
        df: pd.DataFrame,
        database: str,
        table: str,
        partition_spec: Optional[List[ tuple[str, str] ]] = None,
        mode: str = "append",
        add_metadata: bool = True,
        source: Optional[str] = None,
        delete_filter: Optional[str] = None,
        merge_keys: Optional[Sequence[str]] = None,
        bulk_arrow: bool = False,
        *,
        overwrite_batch_ids: Optional[Sequence[str]] = None,
    ) -> str:
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        if mode != "append":
            raise ValueError(
                f"FotMob PyIceberg writer supports only mode='append', got {mode!r}"
            )
        if bulk_arrow:
            raise ValueError("FotMob PyIceberg writer does not use Trino bulk_arrow")
        if delete_filter and overwrite_batch_ids:
            raise ValueError("delete_filter and overwrite_batch_ids are mutually exclusive")
        if merge_keys and (delete_filter or overwrite_batch_ids):
            raise ValueError("merge_keys cannot be combined with orphan batch delete")

        self.check_write_authority(mutation=True)
        if df.empty:
            logger.warning("Empty DataFrame, skipping write to %s.%s", database, table)
            return f"{self.catalog}.{database}.{table}"

        if add_metadata:
            df = self._add_metadata_columns(df, source or "fotmob")

        resolved_overwrites = (
            tuple(dict.fromkeys(str(b) for b in overwrite_batch_ids))
            if overwrite_batch_ids
            else _parse_target_batch_delete_filter(delete_filter)
            if delete_filter
            else ()
        )
        partition_cols = tuple(col for col, _ in (partition_spec or ()))
        arrow_table = self._pandas_to_arrow(df)
        pywriter = self._get_pyiceberg_writer()
        target = ensure_fotmob_pyiceberg_table(
            pywriter,
            database,
            table,
            incoming_schema=arrow_table.schema,
            partition_cols=partition_cols,
        )
        target_pa_schema = schema_to_pyarrow(target.schema())
        normalized_rows = coerce_rows_for_arrow_schema(
            arrow_table.to_pylist(),
            target_pa_schema,
        )
        effective_source = self.source

        if merge_keys:
            self._commit_upsert(
                pywriter=pywriter,
                database=database,
                table=table,
                rows=normalized_rows,
                merge_keys=tuple(merge_keys),
                partition_cols=partition_cols,
                target_pa_schema=target_pa_schema,
                source=effective_source,
            )
        elif resolved_overwrites:
            self._commit_with_orphan_overwrite(
                pywriter=pywriter,
                database=database,
                table=table,
                rows=normalized_rows,
                overwrite_batch_ids=resolved_overwrites,
                partition_cols=partition_cols,
                target_pa_schema=target_pa_schema,
                source=effective_source,
            )
        else:
            # Validate non-null partition columns up front, then commit all
            # multi-partition rows in ONE single atomic Iceberg snapshot commit.
            _group_rows_by_scope(normalized_rows, partition_cols, target_pa_schema)
            self.check_write_authority(mutation=True)
            pywriter.commit_batch(
                normalized_rows,
                WriteSpec(
                    database=database,
                    table=table,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source=effective_source,
                ),
            )

        self._mutation_epoch += 1
        self.check_write_authority(mutation=True)
        return f"{self.catalog}.{database}.{table}"

    def _commit_upsert(
        self,
        *,
        pywriter: PyIcebergBronzeWriter,
        database: str,
        table: str,
        rows: list[dict[str, Any]],
        merge_keys: tuple[str, ...],
        partition_cols: tuple[str, ...],
        target_pa_schema: pa.Schema,
        source: str,
    ) -> None:
        scope_cols = partition_cols or merge_keys
        scoped_batches = _group_rows_by_scope(rows, scope_cols, target_pa_schema)
        incoming_scopes_by_key: dict[tuple[Any, ...], tuple[Any, ...]] = {}
        for scope_filter, scope_rows in scoped_batches:
            scope_sig = tuple(_normalize_scalar(scope_filter[c]) for c in scope_cols)
            for row in scope_rows:
                key_sig = tuple(_normalize_scalar(row.get(k)) for k in merge_keys)
                incoming_scopes_by_key[key_sig] = scope_sig

        if partition_cols:
            existing_keys = pywriter.scan_keys(
                database,
                table,
                (*merge_keys, *partition_cols),
            ).to_pylist()
            stale_scopes: dict[tuple[Any, ...], tuple[dict[str, Any], set[tuple[Any, ...]]]] = {}
            field_types = {field.name: field.type for field in target_pa_schema}
            for row in existing_keys:
                key_sig = tuple(_normalize_scalar(row.get(k)) for k in merge_keys)
                new_scope_sig = incoming_scopes_by_key.get(key_sig)
                if new_scope_sig is None:
                    continue
                old_scope_map = {
                    col: _coerce_value_for_arrow_type(row.get(col), field_types[col])
                    for col in partition_cols
                }
                old_scope_sig = tuple(_normalize_scalar(old_scope_map[c]) for c in partition_cols)
                if old_scope_sig != new_scope_sig:
                    stale_scopes.setdefault(old_scope_sig, (old_scope_map, set()))[1].add(key_sig)

            for old_scope_map, drop_keys in stale_scopes.values():
                self.check_write_authority(mutation=True)
                existing_scope_rows = pywriter.scan_table(
                    database, table, row_filter=old_scope_map
                ).to_pylist()
                kept = [
                    r
                    for r in existing_scope_rows
                    if tuple(_normalize_scalar(r.get(k)) for k in merge_keys) not in drop_keys
                ]
                pywriter.commit_batch(
                    kept,
                    WriteSpec(
                        database=database,
                        table=table,
                        mode="replace_scope",
                        natural_key=(),
                        scope_filter=old_scope_map,
                        source=source,
                        min_replace_ratio=1e-9,
                        allow_empty_replace=True,
                    ),
                )

        for scope_filter, scope_rows in scoped_batches:
            self.check_write_authority(mutation=True)
            pywriter.commit_batch(
                scope_rows,
                WriteSpec(
                    database=database,
                    table=table,
                    mode="upsert_scope",
                    natural_key=merge_keys,
                    scope_filter=scope_filter,
                    source=source,
                ),
            )

    def _commit_with_orphan_overwrite(
        self,
        *,
        pywriter: PyIcebergBronzeWriter,
        database: str,
        table: str,
        rows: list[dict[str, Any]],
        overwrite_batch_ids: tuple[str, ...],
        partition_cols: tuple[str, ...],
        target_pa_schema: pa.Schema,
        source: str,
    ) -> None:
        orphan_set = frozenset(overwrite_batch_ids)
        scope_cols = partition_cols or ("_target_batch_id",)
        incoming_by_scope: dict[tuple[Any, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
        ordered_scopes: list[tuple[Any, ...]] = []
        for scope_filter, scope_rows in _group_rows_by_scope(rows, scope_cols, target_pa_schema):
            sig = tuple(_normalize_scalar(scope_filter[c]) for c in scope_cols)
            ordered_scopes.append(sig)
            incoming_by_scope[sig] = (scope_filter, scope_rows)

        field_types = {field.name: field.type for field in target_pa_schema}
        scanned = pywriter.scan_keys(
            database,
            table,
            ("_target_batch_id", *scope_cols),
        ).to_pylist()
        orphan_scopes: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in scanned:
            if str(row.get("_target_batch_id")) not in orphan_set:
                continue
            scope_map = {
                col: _coerce_value_for_arrow_type(row.get(col), field_types[col])
                for col in scope_cols
            }
            if any(val is None for val in scope_map.values()):
                continue
            sig = tuple(_normalize_scalar(scope_map[c]) for c in scope_cols)
            if sig not in orphan_scopes:
                orphan_scopes[sig] = scope_map
                if sig not in incoming_by_scope:
                    ordered_scopes.append(sig)

        non_orphan_rows: list[dict[str, Any]] = []
        for sig in ordered_scopes:
            if sig in orphan_scopes:
                self.check_write_authority(mutation=True)
                scope_filter = orphan_scopes[sig]
                incoming_rows = incoming_by_scope[sig][1] if sig in incoming_by_scope else []
                existing_rows = pywriter.scan_table(
                    database, table, row_filter=scope_filter
                ).to_pylist()
                kept_existing = [
                    r for r in existing_rows if str(r.get("_target_batch_id")) not in orphan_set
                ]
                pywriter.commit_batch(
                    kept_existing + incoming_rows,
                    WriteSpec(
                        database=database,
                        table=table,
                        mode="replace_scope",
                        natural_key=(),
                        scope_filter=scope_filter,
                        source=source,
                        min_replace_ratio=1e-9,
                        allow_empty_replace=True,
                    ),
                )
            else:
                non_orphan_rows.extend(incoming_by_scope[sig][1])

        if non_orphan_rows:
            self.check_write_authority(mutation=True)
            pywriter.commit_batch(
                non_orphan_rows,
                WriteSpec(
                    database=database,
                    table=table,
                    mode="append",
                    natural_key=(),
                    scope_filter={},
                    source=source,
                ),
            )
