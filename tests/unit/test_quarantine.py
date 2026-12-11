"""Unit tests for adapting rejected rows to the persistence layer."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from config.settings import DQConfig, Settings
from etl.contracts import RejectedRow, RuleFamily, Violation
from validation.quarantine import fetch_quarantined_rows, persist_rejected_rows


@pytest.mark.unit
def test_persist_rejected_rows_preserves_payload_and_truncates_each_reason(
    dq_config: DQConfig,
) -> None:
    config = dq_config.model_copy(
        update={"quarantine": dq_config.quarantine.model_copy(update={"max_reason_length": 64})}
    )
    rejected = RejectedRow(
        row_number=4,
        transaction_id="TXN4",
        raw={"transaction_id": "TXN4", "amount": "invalid"},
        violations=[
            Violation(
                family=RuleFamily.SCHEMA,
                field="amount",
                row_number=4,
                message="x" * 100,
            ),
            Violation(
                family=RuleFamily.RANGE,
                field="amount",
                row_number=4,
                message="Amount is below the allowed minimum",
            ),
        ],
    )
    conn = MagicMock()

    with patch("validation.quarantine.upsert_quarantined_rows", return_value=1) as upsert:
        count = persist_rejected_rows(
            "run-1",
            "batch.csv",
            [rejected],
            conn=conn,
            config=config,
        )

    assert count == 1
    upsert.assert_called_once()
    records = upsert.call_args.args[0]
    assert records == [
        {
            "run_id": "run-1",
            "source_file": "batch.csv",
            "row_number": 4,
            "transaction_id": "TXN4",
            "rule_families": ["range", "schema"],
            "failure_reasons": [
                {"family": "schema", "field": "amount", "message": "x" * 61 + "..."},
                {
                    "family": "range",
                    "field": "amount",
                    "message": "Amount is below the allowed minimum",
                },
            ],
            "raw_record": {"transaction_id": "TXN4", "amount": "invalid"},
        }
    ]
    assert upsert.call_args.kwargs == {"conn": conn, "config": config, "settings": None}


@pytest.mark.unit
def test_persist_rejected_rows_skips_empty_input() -> None:
    with patch("validation.quarantine.upsert_quarantined_rows") as upsert:
        assert persist_rejected_rows("run-1", "batch.csv", []) == 0

    upsert.assert_not_called()


@pytest.mark.unit
def test_fetch_quarantined_rows_delegates_with_resolved_config(
    dq_config: DQConfig,
    settings: Settings,
) -> None:
    expected = [{"run_id": "run-1", "row_number": 3}]
    with patch(
        "validation.quarantine._fetch_quarantined_rows",
        return_value=expected,
    ) as fetch:
        rows = fetch_quarantined_rows("run-1", settings=settings)

    assert rows == expected
    fetch.assert_called_once_with(
        "run-1",
        config=dq_config,
        settings=settings,
    )
