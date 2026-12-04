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
from contextlib import contextmanager
from typing import Any

import psycopg2
from psycopg2.extensions import connection as pg_connection
from psycopg2.extras import Json, RealDictCursor, execute_values

from config.settings import DQConfig, Settings, get_settings
from etl.contracts import (
    PermanentPipelineError,
    PipelineRun,
    RunCountersSnapshot,
    RunStatus,
    TransientPipelineError,
)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def _translate_db_error(exc: Exception) -> PermanentPipelineError | TransientPipelineError:
    if isinstance(exc, (PermanentPipelineError, TransientPipelineError)):
        return exc
    if isinstance(exc, (psycopg2.IntegrityError, psycopg2.DataError, psycopg2.ProgrammingError)):
        return PermanentPipelineError(str(exc))
    if isinstance(
        exc, (psycopg2.OperationalError, psycopg2.InterfaceError, psycopg2.DatabaseError)
    ):
        return TransientPipelineError(str(exc))
    return TransientPipelineError(str(exc))


def _validate_identifier(identifier: str) -> str:
    if not _IDENTIFIER_RE.match(identifier):
        raise PermanentPipelineError(f"Unsafe SQL identifier: {identifier!r}")
    return identifier


@contextmanager
def get_connection(settings: Settings | None = None) -> Iterator[pg_connection]:
    """Yield a committed transaction or translate failures into pipeline errors."""
    resolved = settings or get_settings()
    conn: pg_connection | None = None
    try:
        conn = psycopg2.connect(resolved.database_dsn)
        yield conn
        conn.commit()
    except Exception as exc:
        if conn is not None and not conn.closed:
            try:
                conn.rollback()
            except Exception:
                pass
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
    """Insert (or restart) a RUNNING audit row for a run id."""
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
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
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
    """Persist extraction/validation counters and per-family failures."""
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
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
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
    """Persist the number of upserted target rows."""
    sql = """
        UPDATE observability.pipeline_runs
        SET records_loaded = %s
        WHERE run_id = %s
    """
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
            cursor.execute(sql, (max(loaded_count, 0), run_id))


def finish_pipeline_run(
    run_id: str,
    status: str,
    error_summary: str | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> None:
    """Finalize a run with a terminal status and computed duration."""
    normalized_status = RunStatus(status).value
    resolved_error = None if normalized_status == RunStatus.SUCCESS.value else error_summary
    sql = """
        UPDATE observability.pipeline_runs
        SET status = %s,
            finished_at = now(),
            duration_seconds = GREATEST(EXTRACT(EPOCH FROM (now() - started_at)), 0.0),
            error_summary = %s
        WHERE run_id = %s
    """
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
            cursor.execute(sql, (normalized_status, resolved_error, run_id))


def load_transactions(
    records: list[dict[str, Any]],
    run_id: str,
    source_file: str,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> int:
    """Upsert transformed rows into ``target.transactions`` idempotently.

    ``ON CONFLICT (transaction_id) DO UPDATE`` must guarantee that retries and
    batch replays converge on the same target state without duplicate primary
    keys.
    """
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
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
            execute_values(cursor, sql, rows)
    return len(rows)


def fetch_reference_account_ids(
    config: DQConfig | None = None,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> set[str]:
    """Return all reference account ids for the referential-integrity rule."""
    table = _validate_identifier(
        config.referential.reference_table if config is not None else "reference.accounts"
    )
    key_col = _validate_identifier(
        config.referential.reference_key if config is not None else "account_id"
    )
    sql = f"SELECT {key_col} FROM {table}"
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor() as cursor:
            cursor.execute(sql)
            return {str(row[0]) for row in cursor.fetchall() if row[0] is not None}


def fetch_pipeline_run(
    run_id: str,
    *,
    conn: pg_connection | None = None,
    settings: Settings | None = None,
) -> PipelineRun | None:
    """Load one pipeline run as a validated contract."""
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
    with _use_connection(conn, settings) as active_conn:
        with active_conn.cursor(cursor_factory=RealDictCursor) as cursor:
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
) -> list[dict[str, Any]]:
    """Aggregate per-DAG telemetry used by the Prometheus exporter."""
    aggregate_sql = """
        SELECT
            dag_id,
            COUNT(*) FILTER (WHERE status = 'SUCCESS') AS runs_success,
            COUNT(*) FILTER (WHERE status = 'FAILED') AS runs_failed,
            COUNT(*) FILTER (WHERE status = 'RUNNING') AS runs_in_flight,
            COALESCE(SUM(records_extracted), 0) AS records_extracted,
            COALESCE(SUM(records_loaded), 0) AS records_loaded,
            COALESCE(SUM(records_rejected), 0) AS records_rejected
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
            duration_seconds,
            records_extracted,
            records_loaded,
            records_rejected,
            rejection_rate,
            failures_by_rule
        FROM observability.v_latest_runs
        ORDER BY dag_id
    """
    failures_sql = """
        SELECT
            dag_id,
            failures_by_rule
        FROM observability.pipeline_runs
    """
    with get_connection(settings) as active_conn:
        with active_conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(aggregate_sql)
            agg_rows = {row["dag_id"]: dict(row) for row in cursor.fetchall()}

            cursor.execute(latest_sql)
            latest_rows = {row["dag_id"]: dict(row) for row in cursor.fetchall()}

            cursor.execute(failures_sql)
            all_failure_rows = [dict(row) for row in cursor.fetchall()]

    totals_by_dag: dict[str, dict[str, int]] = {}
    for item in all_failure_rows:
        dag = str(item["dag_id"])
        bucket = totals_by_dag.setdefault(dag, {})
        raw_failures = item.get("failures_by_rule") or {}
        if isinstance(raw_failures, str):
            raw_failures = json.loads(raw_failures)
        for family, count in raw_failures.items():
            bucket[str(family)] = bucket.get(str(family), 0) + int(count)

    snapshots: list[dict[str, Any]] = []
    for dag_id, agg in agg_rows.items():
        latest = latest_rows.get(dag_id, {})
        finished_at = latest.get("finished_at")
        reported_ts = finished_at.timestamp() if finished_at is not None else None
        success_ts = reported_ts if latest.get("status") == RunStatus.SUCCESS.value else None
        snapshots.append(
            {
                "dag_id": dag_id,
                "runs_success": int(agg["runs_success"]),
                "runs_failed": int(agg["runs_failed"]),
                "runs_in_flight": int(agg["runs_in_flight"]),
                "records_extracted": int(agg["records_extracted"]),
                "records_loaded": int(agg["records_loaded"]),
                "records_rejected": int(agg["records_rejected"]),
                "rejection_rate": float(latest.get("rejection_rate") or 0.0),
                "failures_by_rule": totals_by_dag.get(dag_id, {}),
                "last_run_status": str(latest.get("status") or ""),
                "last_run_duration_seconds": (
                    float(latest["duration_seconds"])
                    if latest.get("duration_seconds") is not None
                    else None
                ),
                "last_success_timestamp_seconds": success_ts,
                "last_reported_timestamp_seconds": reported_ts,
            }
        )
    return snapshots
