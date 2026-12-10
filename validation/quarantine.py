"""Adapt rejected-row contracts to the PostgreSQL quarantine store."""

from __future__ import annotations

from typing import Any

from psycopg2.extensions import connection as pg_connection

from config.settings import DQConfig, Settings, get_settings, load_dq_config
from etl.contracts import RejectedRow
from etl.load import (
    fetch_quarantined_rows as _fetch_quarantined_rows,
    upsert_quarantined_rows,
)


def _resolve_config(config: DQConfig | None, settings: Settings | None) -> DQConfig:
    if config is not None:
        return config
    resolved_settings = settings or get_settings()
    return load_dq_config(resolved_settings.dq_rules_path)


def _truncate_reason(message: str | None, limit: int) -> str | None:
    if message is None or len(message) <= limit:
        return message
    return message[: limit - 3] + "..."


def persist_rejected_rows(
    run_id: str,
    source_file: str,
    rejected_rows: list[RejectedRow],
    *,
    conn: pg_connection | None = None,
    config: DQConfig | None = None,
    settings: Settings | None = None,
) -> int:
    """Persist one quarantine row per rejected source row.

    ``ON CONFLICT (run_id, row_number) DO UPDATE`` must make retries idempotent:
    a failed Airflow task can re-quarantine the same batch without duplicates.
    """

    if not rejected_rows:
        return 0

    resolved_config = _resolve_config(config, settings)
    max_reason_length = resolved_config.quarantine.max_reason_length
    records = [
        {
            "run_id": run_id,
            "source_file": source_file,
            "row_number": row.row_number,
            "transaction_id": row.transaction_id,
            "rule_families": row.rule_families,
            "failure_reasons": [
                {
                    **reason,
                    "message": _truncate_reason(reason["message"], max_reason_length),
                }
                for reason in row.failure_reasons
            ],
            "raw_record": row.raw,
        }
        for row in rejected_rows
    ]
    return upsert_quarantined_rows(
        records,
        conn=conn,
        config=resolved_config,
        settings=settings,
    )


def fetch_quarantined_rows(
    run_id: str,
    *,
    settings: Settings | None = None,
) -> list[dict[str, Any]]:
    """Return quarantined rows for a run, ordered by source row number."""

    resolved_config = _resolve_config(None, settings)
    return _fetch_quarantined_rows(
        run_id,
        config=resolved_config,
        settings=settings,
    )
