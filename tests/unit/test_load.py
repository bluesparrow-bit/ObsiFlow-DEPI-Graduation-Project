"""Unit tests for PostgreSQL persistence helpers in ``etl.load``."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import psycopg2
import pytest

from config.settings import DQConfig, Settings
from etl.contracts import (
    PermanentPipelineError,
    RunCountersSnapshot,
    RunStatus,
    TransientPipelineError,
)
from etl.load import (
    fetch_metrics_snapshots,
    fetch_pipeline_run,
    fetch_quarantined_rows,
    fetch_reference_account_ids,
    finish_pipeline_run,
    get_connection,
    load_transactions,
    start_pipeline_run,
    update_run_loaded,
    update_run_progress,
    upsert_quarantined_rows,
)


def _mock_conn() -> MagicMock:
    conn = MagicMock()
    conn.closed = 0
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    conn.cursor.return_value.__exit__.return_value = None
    return conn


@pytest.mark.unit
def test_get_connection_commits_and_closes_on_success() -> None:
    conn = _mock_conn()
    with (
        patch("etl.load.psycopg2.connect", return_value=conn),
        get_connection(Settings()) as active,
    ):
        assert active is conn

    conn.commit.assert_called_once()
    conn.rollback.assert_not_called()
    conn.close.assert_called_once()


@pytest.mark.unit
def test_get_connection_translates_operational_error_to_transient() -> None:
    conn = _mock_conn()
    with (
        patch("etl.load.psycopg2.connect", return_value=conn),
        pytest.raises(TransientPipelineError, match="connection lost"),
        get_connection(Settings()),
    ):
        raise psycopg2.OperationalError("connection lost")

    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.unit
def test_get_connection_translates_integrity_error_to_permanent() -> None:
    conn = _mock_conn()
    with (
        patch("etl.load.psycopg2.connect", return_value=conn),
        pytest.raises(PermanentPipelineError, match="duplicate key"),
        get_connection(Settings()),
    ):
        raise psycopg2.IntegrityError("duplicate key")

    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.unit
def test_start_pipeline_run_inserts_or_resets_running_row() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value

    start_pipeline_run(
        run_id="run-1",
        dag_id="dq_etl_pipeline",
        source_file="data/sample_valid.csv",
        batch_id="sample_valid",
        conn=conn,
    )

    cursor.execute.assert_called_once()
    sql, params = cursor.execute.call_args.args
    assert "ON CONFLICT (run_id) DO UPDATE" in sql
    assert "error_summary = NULL" in sql
    assert params == (
        "run-1",
        "dq_etl_pipeline",
        "sample_valid",
        "data/sample_valid.csv",
        "RUNNING",
    )


@pytest.mark.unit
def test_update_run_progress_and_loaded_persist_counters() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value
    counters = RunCountersSnapshot(extracted=12, valid=10, rejected=2)

    update_run_progress(
        run_id="run-1",
        counters=counters,
        failures_by_rule={"duplicate": 1, "referential": 1},
        conn=conn,
    )
    update_run_loaded(run_id="run-1", loaded_count=10, conn=conn)

    assert cursor.execute.call_count == 2
    progress_params = cursor.execute.call_args_list[0].args[1]
    assert progress_params[0] == 12
    assert progress_params[1] == 10
    assert progress_params[2] == 2
    assert progress_params[3] == pytest.approx(2 / 12, rel=1e-5)
    assert progress_params[6] == "run-1"

    loaded_params = cursor.execute.call_args_list[1].args[1]
    assert loaded_params == (10, "run-1")


@pytest.mark.unit
def test_finish_pipeline_run_clears_error_summary_on_success() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value

    finish_pipeline_run("run-1", "SUCCESS", error_summary="stale error", conn=conn)

    sql, params = cursor.execute.call_args.args
    assert "duration_seconds" in sql
    assert params == ("SUCCESS", None, "run-1")


@pytest.mark.unit
def test_finish_pipeline_run_keeps_error_summary_on_failure() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value

    finish_pipeline_run("run-1", "FAILED", error_summary="boom", conn=conn)

    _, params = cursor.execute.call_args.args
    assert params == ("FAILED", "boom", "run-1")


@pytest.mark.unit
def test_load_transactions_returns_zero_when_empty() -> None:
    conn = _mock_conn()
    assert load_transactions([], run_id="run-1", source_file="a.csv", conn=conn) == 0
    conn.cursor.assert_not_called()


@pytest.mark.unit
def test_load_transactions_upserts_rows_idempotently() -> None:
    conn = _mock_conn()
    records = [
        {
            "transaction_id": "TXN00000001",
            "account_id": "ACC000001",
            "txn_type": "DEPOSIT",
            "amount": Decimal("100.00"),
            "currency": "USD",
            "txn_date": date(2025, 1, 15),
            "channel": "ONLINE",
            "status": "POSTED",
        }
    ]

    with patch("etl.load.execute_values") as mock_exec:
        count = load_transactions(records, run_id="run-1", source_file="sample.csv", conn=conn)

    assert count == 1
    mock_exec.assert_called_once()
    _, sql, rows = mock_exec.call_args.args
    assert "ON CONFLICT (transaction_id) DO UPDATE" in sql
    assert rows[0][-2:] == ("sample.csv", "run-1")


@pytest.mark.unit
def test_upsert_quarantined_rows_is_idempotent_and_uses_configured_table(
    dq_config: DQConfig,
) -> None:
    conn = _mock_conn()
    records = [
        {
            "run_id": "run-1",
            "source_file": "sample.csv",
            "row_number": 2,
            "transaction_id": "TXN00000001",
            "rule_families": ["null", "range"],
            "failure_reasons": [
                {"family": "null", "field": "amount", "message": "amount is blank"}
            ],
            "raw_record": {"transaction_id": "TXN00000001", "amount": ""},
        }
    ]
    config = dq_config.model_copy(
        update={
            "quarantine": dq_config.quarantine.model_copy(update={"table": "quality.test_errors"})
        }
    )

    with patch("etl.load.execute_values") as mock_exec:
        count = upsert_quarantined_rows(records, config=config, conn=conn)

    assert count == 1
    mock_exec.assert_called_once()
    _, sql, rows = mock_exec.call_args.args
    assert "INSERT INTO quality.test_errors" in sql
    assert "ON CONFLICT (run_id, row_number) DO UPDATE" in sql
    assert "failure_reasons = EXCLUDED.failure_reasons" in sql
    assert rows[0][:5] == (
        "run-1",
        "sample.csv",
        2,
        "TXN00000001",
        ["null", "range"],
    )
    assert rows[0][5].adapted == records[0]["failure_reasons"]
    assert rows[0][6].adapted == records[0]["raw_record"]


@pytest.mark.unit
def test_upsert_quarantined_rows_skips_empty_input(dq_config: DQConfig) -> None:
    conn = _mock_conn()

    assert upsert_quarantined_rows([], config=dq_config, conn=conn) == 0

    conn.cursor.assert_not_called()


@pytest.mark.unit
def test_upsert_quarantined_rows_rejects_unsafe_table_name(dq_config: DQConfig) -> None:
    conn = _mock_conn()
    unsafe_config = dq_config.model_copy(
        update={
            "quarantine": dq_config.quarantine.model_copy(
                update={"table": "quality.errors; DROP TABLE users"}
            )
        }
    )

    with pytest.raises(PermanentPipelineError, match="Unsafe SQL identifier"):
        upsert_quarantined_rows(
            [{"run_id": "run-1"}],
            config=unsafe_config,
            conn=conn,
        )

    conn.cursor.assert_not_called()


@pytest.mark.unit
def test_fetch_quarantined_rows_orders_by_row_and_uses_configured_table(
    dq_config: DQConfig,
) -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [{"row_number": 2}, {"row_number": 7}]
    config = dq_config.model_copy(
        update={
            "quarantine": dq_config.quarantine.model_copy(update={"table": "quality.test_errors"})
        }
    )

    rows = fetch_quarantined_rows("run-1", config=config, conn=conn)

    assert rows == [{"row_number": 2}, {"row_number": 7}]
    sql, params = cursor.execute.call_args.args
    assert "FROM quality.test_errors" in sql
    assert "ORDER BY row_number" in sql
    assert params == ("run-1",)


@pytest.mark.unit
def test_fetch_reference_account_ids_returns_string_set() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [("ACC000001",), ("ACC000002",), (None,)]

    accounts = fetch_reference_account_ids(conn=conn)

    assert accounts == {"ACC000001", "ACC000002"}


@pytest.mark.unit
def test_fetch_pipeline_run_returns_validated_contract_or_none() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    assert fetch_pipeline_run("missing", conn=conn) is None

    now = datetime(2025, 1, 15, 12, 0, tzinfo=UTC)
    cursor.fetchone.return_value = {
        "run_id": "run-1",
        "dag_id": "dq_etl_pipeline",
        "batch_id": "sample_valid",
        "source_file": "data/sample_valid.csv",
        "status": "SUCCESS",
        "started_at": now,
        "finished_at": now,
        "duration_seconds": 1.25,
        "records_extracted": 20,
        "records_valid": 20,
        "records_loaded": 20,
        "records_rejected": 0,
        "rejection_rate": Decimal("0.000000"),
        "failures_by_rule": {"null": 0},
        "error_summary": None,
    }

    run = fetch_pipeline_run("run-1", conn=conn)
    assert run is not None
    assert run.status is RunStatus.SUCCESS
    assert run.records_loaded == 20


@pytest.mark.unit
def test_fetch_metrics_snapshots_preserves_last_success_and_latest_failures() -> None:
    conn = _mock_conn()
    cursor = conn.cursor.return_value.__enter__.return_value
    last_success = datetime(2025, 1, 15, 12, 0, tzinfo=UTC)
    latest_failed = datetime(2025, 1, 15, 12, 10, tzinfo=UTC)

    cursor.fetchall.side_effect = [
        [
            {
                "dag_id": "dq_etl_pipeline",
                "success_runs": 2,
                "failed_runs": 1,
                "running_runs": 0,
                "extracted_total": 32,
                "loaded_total": 30,
                "rejected_total": 2,
                "last_success_at": last_success,
            }
        ],
        [
            {
                "dag_id": "dq_etl_pipeline",
                "run_id": "run-3",
                "status": "FAILED",
                "started_at": latest_failed,
                "finished_at": latest_failed,
                "reported_at": latest_failed,
                "duration_seconds": 3.5,
                "records_extracted": 12,
                "records_loaded": 10,
                "records_rejected": 2,
                "rejection_rate": Decimal("0.166667"),
                "failures_by_rule": {"referential": 2},
            }
        ],
    ]

    with patch("etl.load.psycopg2.connect", return_value=conn):
        snapshots = fetch_metrics_snapshots(settings=Settings())

    assert len(snapshots) == 1
    snap = snapshots[0]
    assert snap["dag_id"] == "dq_etl_pipeline"
    assert snap["success_runs"] == 2
    assert snap["failed_runs"] == 1
    assert snap["running_runs"] == 0
    assert snap["extracted_total"] == 32
    assert snap["loaded_total"] == 30
    assert snap["rejected_total"] == 2
    assert snap["latest_failures_by_rule"] == {"referential": 2}
    assert snap["latest_status"] == "FAILED"
    assert snap["last_success_at"] == last_success.timestamp()
    assert snap["last_reported_at"] == latest_failed.timestamp()
