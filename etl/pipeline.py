"""Airflow-independent pipeline stage service interface.

[DE] + [OR] Implement these stages.  [OR] owns begin_run_stage,
finalize_run_stage and mark_run_failed_stage (run audit logging, OR-06).
Each stage must persist enough state (run row, quarantine rows, staging JSON)
that a retry is safe and no dataframe ever crosses an XCom boundary.
"""

from __future__ import annotations

import argparse
import json
import logging
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any

from config.settings import DQConfig, Settings, get_settings, load_dq_config
from etl.contracts import (
    PermanentPipelineError,
    PipelineRun,
    RunCountersSnapshot,
    TransactionRecord,
)
from etl.extract import extract_batch
from etl.load import (
    fetch_pipeline_run,
    fetch_reference_account_ids,
    finish_pipeline_run,
    get_connection,
    load_transactions,
    start_pipeline_run,
    update_run_loaded,
    update_run_progress,
)
from etl.transform import transform_records
from validation.engine import validate_batch
from validation.quarantine import persist_rejected_rows

logger = logging.getLogger(__name__)


def _truncate(value: str, limit: int = 2000) -> str:
    """Keep error summaries small enough for the audit table and dashboards."""

    return value if len(value) <= limit else value[: limit - 3] + "..."


def _staging_path(run_id: str, settings: Settings) -> Path:
    """Return the deterministic staging JSON path for a pipeline run."""

    safe_id = "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in run_id)
    return settings.staging_dir / f"{safe_id}.json"


def _refresh_metrics_best_effort(settings: Settings) -> None:
    """Refresh Prometheus metrics without ever failing the pipeline run.

    Telemetry is advisory: a missing optional dependency or an unreachable
    database must never change the audit outcome of an otherwise valid run.
    """

    with suppress(ImportError):
        from monitoring.metrics import refresh_metrics_from_db

        refresh_metrics_from_db(settings=settings)


def begin_run_stage(
    run_id: str,
    source_file: str,
    dag_id: str | None = None,
    *,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """[OR-06] Create the RUNNING audit row and return serializable run metadata."""

    resolved = settings or get_settings()
    resolved.ensure_runtime_directories()
    resolved_dag_id = dag_id or resolved.pipeline_dag_id
    source = Path(source_file)
    batch_id = source.stem
    start_pipeline_run(
        run_id=run_id,
        dag_id=resolved_dag_id,
        source_file=str(source),
        batch_id=batch_id,
        settings=resolved,
    )
    return {
        "run_id": run_id,
        "dag_id": resolved_dag_id,
        "source_file": str(source),
        "batch_id": batch_id,
    }


def extract_and_validate_stage(
    run_id: str,
    source_file: str,
    *,
    settings: Settings | None = None,
    config: DQConfig | None = None,
) -> dict[str, Any]:
    """Extract, validate, quarantine, and stage valid records.

    Blocking batch violations (missing columns, row-count bounds) must persist
    progress and then raise a permanent pipeline error.
    """

    resolved = settings or get_settings()
    resolved.ensure_runtime_directories()
    resolved_config = config or load_dq_config(resolved.dq_rules_path)
    staging_file = _staging_path(run_id, resolved)

    extract_res = extract_batch(source_file)
    if extract_res.fatal:
        raise PermanentPipelineError(
            extract_res.error or f"Extraction failed ({extract_res.error_kind}): {source_file}"
        )

    with get_connection(resolved) as conn:
        reference_ids = fetch_reference_account_ids(
            config=resolved_config,
            conn=conn,
            settings=resolved,
        )

    validation_res = validate_batch(
        frame=extract_res.frame,
        config=resolved_config,
        reference_ids=reference_ids,
        source_file=extract_res.source_file,
    )

    counters = RunCountersSnapshot(
        extracted=validation_res.total_rows,
        valid=len(validation_res.valid_records),
        rejected=len(validation_res.rejected_rows),
    )

    blocking_summary: str | None = None
    if validation_res.is_blocking:
        blocking_msgs = [v.message for v in validation_res.batch_violations if v.blocking]
        blocking_summary = _truncate("; ".join(blocking_msgs) or "Blocking batch DQ violation")

    with get_connection(resolved) as conn:
        update_run_progress(
            run_id=run_id,
            counters=counters,
            failures_by_rule=validation_res.failures_by_family,
            error_summary=blocking_summary,
            conn=conn,
            settings=resolved,
        )
        if validation_res.rejected_rows:
            persist_rejected_rows(
                run_id=run_id,
                source_file=extract_res.source_file,
                rejected_rows=validation_res.rejected_rows,
                conn=conn,
                config=resolved_config,
                settings=resolved,
            )

    if validation_res.is_blocking:
        raise PermanentPipelineError(blocking_summary or "Blocking batch DQ violation")

    staged_payload = {
        "run_id": run_id,
        "source_file": extract_res.source_file,
        "records": [rec.model_dump(mode="json") for rec in validation_res.valid_records],
    }
    staging_file.write_text(json.dumps(staged_payload, ensure_ascii=False), encoding="utf-8")

    return {
        "run_id": run_id,
        "source_file": extract_res.source_file,
        "staging_file": str(staging_file),
        "extracted_count": counters.extracted,
        "valid_count": counters.valid,
        "rejected_count": counters.rejected,
        "rejection_rate": counters.rejection_rate,
    }


def transform_and_load_stage(
    run_id: str,
    *,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Read staged records, transform them, and idempotently upsert the target."""

    resolved = settings or get_settings()
    staging_file = _staging_path(run_id, resolved)
    if not staging_file.exists():
        raise PermanentPipelineError(f"Missing staging artifact for run {run_id}: {staging_file}")

    payload = json.loads(staging_file.read_text(encoding="utf-8"))
    source_file = str(payload.get("source_file") or "")
    raw_records = payload.get("records") or []

    validated_records = [TransactionRecord.model_validate(item) for item in raw_records]
    transformed_rows = transform_records(validated_records)

    with get_connection(resolved) as conn:
        loaded_count = load_transactions(
            transformed_rows,
            run_id=run_id,
            source_file=source_file,
            conn=conn,
            settings=resolved,
        )
        update_run_loaded(
            run_id=run_id,
            loaded_count=loaded_count,
            conn=conn,
            settings=resolved,
        )

    return {
        "run_id": run_id,
        "source_file": source_file,
        "loaded_count": loaded_count,
    }


def finalize_run_stage(
    run_id: str,
    *,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """[OR-06] Mark a run SUCCESS and return its final persisted contract."""

    resolved = settings or get_settings()
    finish_pipeline_run(run_id, "SUCCESS", settings=resolved)
    run = fetch_pipeline_run(run_id, settings=resolved)
    if run is None:
        raise PermanentPipelineError(f"Run disappeared during finalization: {run_id}")
    return run.model_dump(mode="json")


def mark_run_failed_stage(
    run_id: str,
    error: BaseException | str,
    *,
    settings: Settings | None = None,
) -> None:
    """[OR-04/06] Best-effort failure finalization used by Airflow callbacks and the CLI.

    A database outage here is logged, not raised: re-raising would hide the
    original root-cause exception.
    """

    resolved = settings or get_settings()
    message = _truncate(str(error) or error.__class__.__name__)
    try:
        finish_pipeline_run(run_id, "FAILED", error_summary=message, settings=resolved)
    except Exception as exc:  # never hide the original failure
        logger.error("Could not mark run %s as FAILED: %s", run_id, exc)


def run_pipeline(
    source_file: str | Path,
    run_id: str | None = None,
    dag_id: str | None = None,
    *,
    settings: Settings | None = None,
    config: DQConfig | None = None,
    emit_metrics: bool = True,
) -> PipelineRun:
    """Execute all stages synchronously (CLI, tests, ad-hoc backfills)."""

    resolved = settings or get_settings()
    active_run_id = run_id or f"manual-{uuid.uuid4().hex[:12]}"
    source_str = str(source_file)

    begin_run_stage(
        run_id=active_run_id,
        source_file=source_str,
        dag_id=dag_id,
        settings=resolved,
    )

    try:
        extract_and_validate_stage(
            run_id=active_run_id,
            source_file=source_str,
            settings=resolved,
            config=config,
        )
        transform_and_load_stage(
            run_id=active_run_id,
            settings=resolved,
        )
        finalize_run_stage(
            run_id=active_run_id,
            settings=resolved,
        )
    except Exception as exc:
        mark_run_failed_stage(active_run_id, exc, settings=resolved)
        if emit_metrics:
            _refresh_metrics_best_effort(resolved)
        raise

    if emit_metrics:
        _refresh_metrics_best_effort(resolved)

    final_run = fetch_pipeline_run(active_run_id, settings=resolved)
    if final_run is None:
        raise PermanentPipelineError(f"Run disappeared after completion: {active_run_id}")
    return final_run


def _build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for manual pipeline runs."""

    parser = argparse.ArgumentParser(description="Run the ObsiFlow DQ/ETL pipeline once.")
    parser.add_argument("--source", required=True, help="CSV batch to process")
    parser.add_argument("--run-id", default=None, help="Explicit run id (defaults to a UUID)")
    parser.add_argument("--dag-id", default=None, help="Logical DAG id for telemetry")
    parser.add_argument("--no-metrics", action="store_true", help="Skip exporter refresh")
    return parser


def main() -> None:
    """CLI entry point: ``python -m etl.pipeline --source data/sample_valid.csv``."""

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = _build_parser().parse_args()
    run = run_pipeline(
        args.source,
        run_id=args.run_id,
        dag_id=args.dag_id,
        emit_metrics=not args.no_metrics,
    )
    print(run.model_dump_json(indent=2))


if __name__ == "__main__":  # pragma: no cover - process entry point
    main()
