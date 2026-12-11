"""PostgreSQL persistence interface.

[DE] Implement every function below.  This is the only module allowed to talk to
PostgreSQL.  Translate database failures into either a retryable
:class:`TransientPipelineError` or a terminal :class:`PermanentPipelineError` so
the orchestration layer can decide whether retries are worthwhile.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from typing import Any

import psycopg2
from psycopg2.extensions import connection as pg_connection
from psycopg2.extras import Json, RealDictCursor, execute_values

from config.settings import DQConfig, Settings, get_settings, load_dq_config
from etl.contracts import (
    MetricSnapshot,
    PermanentPipelineError,
    PipelineRun,
    RunCountersSnapshot,
    RunStatus,
    TransientPipelineError,
)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def _translate_db_error(exc: Exception) -> PermanentPipelineError | TransientPipelineError:
    if isinstance(exc, PermanentPipelineError | TransientPipelineError):
        return exc
    if isinstance(exc, psycopg2.IntegrityError | psycopg2.DataError | psycopg2.ProgrammingError):
        return PermanentPipelineError(str(exc))
    if isinstance(exc, psycopg2.Error):
        return TransientPipelineError(str(exc))
    return PermanentPipelineError(str(exc))


def _validate_identifier(identifier: str) -> str:
    if not _IDENTIFIER_RE.match(identifier):
        raise PermanentPipelineError(f"Unsafe SQL identifier: {identifier!r}")
    return identifier


def _resolve_dq_config(config: DQConfig | None, settings: Settings | None) -> DQConfig:
    if config is not None:
        return config
    resolved_settings = settings or get_settings()
    return load_dq_config(resolved_settings.dq_rules_path)


@contextmanager
def get_connection(settings: Settings | None = None) -> Iterator[pg_connection]:
    resolved = settings or get_settings()
    conn: pg_connection | None = None
    try:
        conn = psycopg2.connect(resolved.database_dsn)
        yield conn
        conn.commit()
    except Exception as exc:
        if conn is not None and not conn.closed:
            with suppress(Exception):
                conn.rollback()
        raise _translate_db_error(exc) from exc
    finally:
        if conn is not None and not conn.closed:
            conn.close()


@contextmanager
def _use_connection(
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> Iterator[pg_connection]:
    if conn is not None:
        try:
            yield conn
        except Exception as exc:
            raise _translate_db_error(exc) from exc
        return

    with get_connection(settings) as managed:
        yield managed


def start_pipeline_run(
    run_id: str,
    dag_id: str,
    source_file: str,
    batch_id: str | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> None:
    sql = """
        INSERT INTO observability.pipeline_runs (
            run_id,
            dag_id,
            batch_id,
            source_file,
            status,
            started_at,
            finished_at,
            duration_seconds,
            records_extracted,
            records_valid,
            records_loaded,
            records_rejected,
            rejection_rate,
            failures_by_rule,
            error_summary
        )
        VALUES (
            %s, %s, %s, %s, %s,
            now(), NULL, NULL,
            0, 0, 0, 0, 0,
            '{}'::jsonb, NULL
        )
        ON CONFLICT (run_id) DO UPDATE SET
            dag_id = EXCLUDED.dag_id,
            batch_id = EXCLUDED.batch_id,
            source_file = EXCLUDED.source_file,
            status = EXCLUDED.status,
            started_at = now(),
            finished_at = NULL,
            duration_seconds = NULL,
            records_extracted = 0,
            records_valid = 0,
            records_loaded = 0,
            records_rejected = 0,
            rejection_rate = 0,
            failures_by_rule = '{}'::jsonb,
            error_summary = NULL
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        cursor.execute(
            sql,
            (run_id, dag_id, batch_id, source_file, RunStatus.RUNNING.value),
        )


def update_run_progress(
    run_id: str,
    counters: RunCountersSnapshot,
    failures_by_rule: dict[str, int],
    error_summary: str | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> None:
    sql = """
        UPDATE observability.pipeline_runs
        SET records_extracted = %s,
            records_valid = %s,
            records_rejected = %s,
            rejection_rate = %s,
            failures_by_rule = %s,
            error_summary = COALESCE(%s, error_summary)
        WHERE run_id = %s
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        cursor.execute(
            sql,
            (
                counters.extracted,
                counters.valid,
                counters.rejected,
                counters.rejection_rate,
                Json(failures_by_rule),
                error_summary,
                run_id,
            ),
        )


def update_run_loaded(
    run_id: str,
    loaded_count: int,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> None:
    sql = """
        UPDATE observability.pipeline_runs
        SET records_loaded = %s
        WHERE run_id = %s
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        cursor.execute(sql, (max(loaded_count, 0), run_id))


def finish_pipeline_run(
    run_id: str,
    status: RunStatus | str,
    error_summary: str | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> None:
    try:
        normalized_status = (
            status.value if isinstance(status, RunStatus) else RunStatus(status).value
        )
    except ValueError as exc:
        raise PermanentPipelineError(f"Invalid pipeline run status: {status!r}") from exc

    resolved_error = None if normalized_status == RunStatus.SUCCESS.value else error_summary
    sql = """
        UPDATE observability.pipeline_runs
        SET status = %s,
            finished_at = now(),
            duration_seconds = GREATEST(EXTRACT(EPOCH FROM (now() - started_at)), 0.0),
            error_summary = %s
        WHERE run_id = %s
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        cursor.execute(sql, (normalized_status, resolved_error, run_id))


def load_transactions(
    records: list[dict[str, Any]],
    run_id: str,
    source_file: str,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> int:
    if not records:
        return 0

    rows = [
        (
            record["transaction_id"],
            record["account_id"],
            record["txn_type"],
            record["amount"],
            record["currency"],
            record["txn_date"],
            record["channel"],
            record["status"],
            source_file,
            run_id,
        )
        for record in records
    ]

    sql = """
        INSERT INTO target.transactions (
            transaction_id,
            account_id,
            txn_type,
            amount,
            currency,
            txn_date,
            channel,
            status,
            source_file,
            load_run_id
        )
        VALUES %s
        ON CONFLICT (transaction_id) DO UPDATE SET
            account_id = EXCLUDED.account_id,
            txn_type = EXCLUDED.txn_type,
            amount = EXCLUDED.amount,
            currency = EXCLUDED.currency,
            txn_date = EXCLUDED.txn_date,
            channel = EXCLUDED.channel,
            status = EXCLUDED.status,
            source_file = EXCLUDED.source_file,
            load_run_id = EXCLUDED.load_run_id
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        execute_values(cursor, sql, rows)
    return len(rows)


def upsert_quarantined_rows(
    records: list[dict[str, Any]],
    *,
    config: DQConfig | None = None,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> int:
    if not records:
        return 0

    resolved_config = _resolve_dq_config(config, settings)
    table = _validate_identifier(resolved_config.quarantine.table)
    rows = [
        (
            record["run_id"],
            record["source_file"],
            record["row_number"],
            record.get("transaction_id"),
            record["rule_families"],
            Json(record["failure_reasons"]),
            Json(record["raw_record"]),
        )
        for record in records
    ]

    sql = f"""
        INSERT INTO {table} (
            run_id,
            source_file,
            row_number,
            transaction_id,
            rule_families,
            failure_reasons,
            raw_record
        )
        VALUES %s
        ON CONFLICT (run_id, row_number) DO UPDATE SET
            source_file = EXCLUDED.source_file,
            transaction_id = EXCLUDED.transaction_id,
            rule_families = EXCLUDED.rule_families,
            failure_reasons = EXCLUDED.failure_reasons,
            raw_record = EXCLUDED.raw_record
    """
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        execute_values(cursor, sql, rows)
    return len(rows)


def fetch_quarantined_rows(
    run_id: str,
    *,
    config: DQConfig | None = None,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> list[dict[str, Any]]:
    resolved_config = _resolve_dq_config(config, settings)
    table = _validate_identifier(resolved_config.quarantine.table)
    sql = f"""
        SELECT
            run_id,
            source_file,
            row_number,
            transaction_id,
            rule_families,
            failure_reasons,
            raw_record,
            created_at
        FROM {table}
        WHERE run_id = %s
        ORDER BY row_number
    """
    with (
        _use_connection(conn, settings) as active_conn,
        active_conn.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute(sql, (run_id,))
        return [dict(row) for row in cursor.fetchall()]


def fetch_reference_account_ids(
    config: DQConfig | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> set[str]:
    table = _validate_identifier(
        config.referential.reference_table if config is not None else "reference.accounts"
    )
    key_col = _validate_identifier(
        config.referential.reference_key if config is not None else "account_id"
    )
    sql = f"SELECT {key_col} FROM {table}"
    with _use_connection(conn, settings) as active_conn, active_conn.cursor() as cursor:
        cursor.execute(sql)
        return {str(row[0]) for row in cursor.fetchall() if row[0] is not None}


def fetch_pipeline_run(
    run_id: str,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> PipelineRun | None:
    sql = """
        SELECT
            run_id,
            dag_id,
            batch_id,
            source_file,
            status,
            started_at,
            finished_at,
            duration_seconds,
            records_extracted,
            records_valid,
            records_loaded,
            records_rejected,
            rejection_rate,
            failures_by_rule,
            error_summary
        FROM observability.pipeline_runs
        WHERE run_id = %s
    """
    with (
        _use_connection(conn, settings) as active_conn,
        active_conn.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute(sql, (run_id,))
        row = cursor.fetchone()

    if row is None:
        return None

    payload = dict(row)
    failures = payload.get("failures_by_rule")
    if isinstance(failures, str):
        payload["failures_by_rule"] = json.loads(failures)
    elif failures is None:
        payload["failures_by_rule"] = {}
    payload["rejection_rate"] = float(payload.get("rejection_rate") or 0.0)
    return PipelineRun.model_validate(payload)


def fetch_metrics_snapshots(
    *,
    settings: Settings | None = None,
) -> list[MetricSnapshot]:
    aggregate_sql = """
        SELECT
            dag_id,
            COUNT(*) FILTER (WHERE status = 'SUCCESS') AS success_runs,
            COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_runs,
            COUNT(*) FILTER (WHERE status = 'RUNNING') AS running_runs,
            COALESCE(SUM(records_extracted), 0) AS extracted_total,
            COALESCE(SUM(records_loaded), 0) AS loaded_total,
            COALESCE(SUM(records_rejected), 0) AS rejected_total,
            MAX(finished_at) FILTER (WHERE status = 'SUCCESS') AS last_success_at
        FROM observability.pipeline_runs
        GROUP BY dag_id
        ORDER BY dag_id
    """
    latest_sql = """
        SELECT
            dag_id,
            run_id,
            status,
            started_at,
            finished_at,
            COALESCE(finished_at, started_at) AS reported_at,
            duration_seconds,
            records_extracted,
            records_loaded,
            records_rejected,
            rejection_rate,
            failures_by_rule
        FROM observability.v_latest_runs
        ORDER BY dag_id
    """
    with (
        get_connection(settings) as active_conn,
        active_conn.cursor(cursor_factory=RealDictCursor) as cursor,
    ):
        cursor.execute(aggregate_sql)
        agg_rows = {row["dag_id"]: dict(row) for row in cursor.fetchall()}

        cursor.execute(latest_sql)
        latest_rows = {row["dag_id"]: dict(row) for row in cursor.fetchall()}

    snapshots: list[MetricSnapshot] = []
    for dag_id, agg in agg_rows.items():
        latest = latest_rows.get(dag_id, {})
        last_success_dt = agg.get("last_success_at")
        reported_dt = (
            latest.get("reported_at") or latest.get("finished_at") or latest.get("started_at")
        )
        raw_failures = latest.get("failures_by_rule") or {}
        if isinstance(raw_failures, str):
            raw_failures = json.loads(raw_failures)
        latest_failures = {str(family): int(count) for family, count in raw_failures.items()}

        snapshots.append(
            {
                "dag_id": str(dag_id),
                "success_runs": int(agg["success_runs"]),
                "failed_runs": int(agg["failed_runs"]),
                "running_runs": int(agg["running_runs"]),
                "extracted_total": int(agg["extracted_total"]),
                "loaded_total": int(agg["loaded_total"]),
                "rejected_total": int(agg["rejected_total"]),
                "last_success_at": last_success_dt.timestamp()
                if last_success_dt is not None
                else None,
                "last_reported_at": reported_dt.timestamp() if reported_dt is not None else None,
                "latest_status": str(latest.get("status") or ""),
                "latest_rejection_rate": float(latest.get("rejection_rate") or 0.0),
                "latest_duration_seconds": (
                    float(latest["duration_seconds"])
                    if latest.get("duration_seconds") is not None
                    else None
                ),
                "latest_failures_by_rule": latest_failures,
            }
        )
    return snapshots
