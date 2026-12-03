"""Transformation interface for validated records.

[DE] Implement deterministic normalization into the target-table shape.  Only
contract-valid records reach this module, and transformations must be idempotent
so a retried Airflow task produces byte-identical rows.
"""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from etl.contracts import PermanentPipelineError, TransactionRecord

_AMOUNT_QUANTIZER = Decimal("0.01")


def transform_record(record: TransactionRecord) -> dict[str, Any]:
    """Normalize one validated record into a partial target row for PostgreSQL loading.

    Batch metadata columns (``source_file`` and ``load_run_id``) are injected later
    by the loader.
    """
    try:
        normalized_amount = record.amount.quantize(_AMOUNT_QUANTIZER, rounding=ROUND_HALF_UP)
    except InvalidOperation as exc:
        raise PermanentPipelineError(
            f"Amount {record.amount!r} exceeds decimal precision for target.transactions"
        ) from exc

    return {
        "transaction_id": record.transaction_id,
        "account_id": record.account_id.upper(),
        "txn_type": record.txn_type.upper(),
        "amount": normalized_amount,
        "currency": record.currency.upper(),
        "txn_date": record.txn_date,
        "channel": record.channel.upper(),
        "status": record.status.upper(),
    }


def transform_records(records: list[TransactionRecord]) -> list[dict[str, Any]]:
    """Transform a batch of validated records, preserving input order."""
    return [transform_record(record) for record in records]
