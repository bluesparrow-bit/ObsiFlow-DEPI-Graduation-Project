# Operations & Observability

This guide outlines the monitoring, operational metrics, and alerting architecture for the ObsiFlow platform.

---

## Observability Architecture

ObsiFlow integrates end-to-end telemetry into every stage of the pipeline:

```text
[ Airflow Pipeline Tasks ]
            │
            ├─► Database Execution Log (PostgreSQL `pipeline_runs`)
            │
            └─► Prometheus Metrics Exporter (HTTP `/metrics`)
                                │
                                ▼
                       [ Prometheus Server ]
                                │
                                ▼
                    [ Grafana Dashboard & Alerts ]
```

---

## Core Operational Metrics

Prometheus tracks the health, volume, and data quality of each pipeline run:

| Metric Name | Type | Description |
|---|---|---|
| `pipeline_runs_total{dag_id,status}` | Gauge | Runs recorded in PostgreSQL, grouped by status (`success`, `failed`, `running`). |
| `pipeline_runs_in_flight{dag_id}` | Gauge | Runs currently in `RUNNING` state. |
| `pipeline_records_processed_total{dag_id}` | Gauge | Total extracted records across all runs. |
| `pipeline_records_loaded_total{dag_id}` | Gauge | Total records upserted into the target table across all runs. |
| `pipeline_records_rejected_total{dag_id}` | Gauge | Total records quarantined across all runs. |
| `pipeline_dq_failures_total{dag_id,rule_family}` | Gauge | Data-quality failures in the most recent run, by rule family (`null`, `duplicate`, `schema`, `row_count`, `range`, `referential`). |
| `pipeline_last_success_timestamp_seconds{dag_id}` | Gauge | Unix timestamp of the most recent successful run; absent until a run is recorded, `0` if none succeeded. |
| `pipeline_last_reported_timestamp_seconds{dag_id}` | Gauge | Unix timestamp of the most recent run report of any status; absent until a run is recorded. |
| `pipeline_last_run_status{dag_id,status}` | Gauge | One-hot indicator of the most recent run status. |
| `pipeline_rejection_rate{dag_id}` | Gauge | Rejected fraction of the most recent run. |
| `pipeline_last_run_duration_seconds{dag_id}` | Gauge | Wall-clock duration of the most recent run. |
| `pipeline_db_up` | Gauge | `1` when the exporter can read PostgreSQL, `0` otherwise. |
| `pipeline_exporter_last_refresh_timestamp_seconds` | Gauge | Unix timestamp of the last successful exporter refresh. |

All thirteen are gauges. Eleven are rebuilt from PostgreSQL on each refresh; `pipeline_db_up` and `pipeline_exporter_last_refresh_timestamp_seconds` report exporter health. Nothing is a monotonically increasing counter, so `rate()` and `increase()` are invalid for these series — read the raw value or use `delta()`.

---

## Planned Alert Scenarios

Four automated alert scenarios are defined to guarantee proactive detection before downstream consumption:

1. **Pipeline Run Failure (`Alert: PipelineRunFailed`)**:
   - Triggers immediately when a task fails permanently after retries have exhausted.
2. **Stale Pipeline (`Alert: PipelineStale`)**:
   - Triggers when the latest successful run is more than 26 hours old (daily schedule plus a 2 hour grace), sustained for 5 minutes.
3. **Never-Reported Pipeline (`Alert: PipelineNeverReported`)**:
   - Triggers if expected pipeline telemetry has not been emitted after scheduled startup window.
4. **High Data-Rejection Rate (`Alert: HighRejectionRate`)**:
   - Triggers when `pipeline_rejection_rate`, the rejected fraction of the most recent run, exceeds `0.10` (10%).

---

## Execution Metadata Logging

Every pipeline execution records a traceable audit row in PostgreSQL containing:
- `run_id`: Unique execution identifier
- `dag_id`: Airflow DAG identifier
- `status`: Final run state (`RUNNING`, `SUCCESS`, `FAILED`)
- `start_time` & `end_time`: Execution timestamps
- `duration_seconds`: Total runtime
- `records_extracted`, `records_loaded`, `records_rejected`: Record counts
- `error_summary`: Diagnostic traceback or error details in the event of failure
