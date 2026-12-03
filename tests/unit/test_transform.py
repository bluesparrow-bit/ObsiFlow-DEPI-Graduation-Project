from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from etl.contracts import PermanentPipelineError, TransactionRecord
from etl.transform import transform_record, transform_records


@pytest.mark.unit
def test_transform_record_normalizes_target_shape() -> None:
    record = TransactionRecord(
        transaction_id=" TXN-1001 ",
        account_id=" acc000001 ",
        txn_type=" deposit ",
        amount=Decimal("125.5"),
        currency=" egp ",
        txn_date=date(2026, 11, 15),
        channel=" mobile ",
        status=" posted ",
    )

    row = transform_record(record)

    assert row == {
        "transaction_id": "TXN-1001",
        "account_id": "ACC000001",
        "txn_type": "DEPOSIT",
        "amount": Decimal("125.50"),
        "currency": "EGP",
        "txn_date": date(2026, 11, 15),
        "channel": "MOBILE",
        "status": "POSTED",
    }


@pytest.mark.unit
def test_transform_record_is_idempotent() -> None:
    record = TransactionRecord(
        transaction_id="TXN-2002",
        account_id="ACC000002",
        txn_type="withdrawal",
        amount=Decimal("49.995"),
        currency="usd",
        txn_date=date(2026, 11, 16),
        channel="atm",
        status="settled",
    )

    first_pass = transform_record(record)
    second_pass = transform_record(record)

    assert first_pass == second_pass
    assert first_pass["amount"] == Decimal("50.00")


@pytest.mark.unit
def test_transform_records_preserves_order_and_handles_empty() -> None:
    assert transform_records([]) == []

    r1 = TransactionRecord(
        transaction_id="TXN-1",
        account_id="ACC000001",
        txn_type="transfer",
        amount=Decimal("10.00"),
        currency="egp",
        txn_date=date(2026, 11, 17),
        channel="online",
        status="posted",
    )
    r2 = TransactionRecord(
        transaction_id="TXN-2",
        account_id="ACC000002",
        txn_type="payment",
        amount=Decimal("20.25"),
        currency="eur",
        txn_date=date(2026, 11, 18),
        channel="pos",
        status="pending",
    )

    rows = transform_records([r1, r2])

    assert [row["transaction_id"] for row in rows] == ["TXN-1", "TXN-2"]
    assert rows[0]["currency"] == "EGP"
    assert rows[1]["currency"] == "EUR"


@pytest.mark.unit
def test_transform_record_rejects_excessive_decimal_precision() -> None:
    huge_record = TransactionRecord(
        transaction_id="TXN-9999",
        account_id="ACC000001",
        txn_type="deposit",
        amount=Decimal("1" * 35),
        currency="EGP",
        txn_date=date(2026, 11, 19),
        channel="branch",
        status="posted",
    )

    with pytest.raises(PermanentPipelineError):
        transform_record(huge_record)


@pytest.mark.unit
def test_transform_record_rejects_amount_above_numeric_range() -> None:
    out_of_range = TransactionRecord(
        transaction_id="TXN-9998",
        account_id="ACC000001",
        txn_type="deposit",
        amount=Decimal("1000000000000"),  # 10**12: 13 integer digits
        currency="EGP",
        txn_date=date(2026, 11, 19),
        channel="branch",
        status="posted",
    )

    with pytest.raises(PermanentPipelineError):
        transform_record(out_of_range)


@pytest.mark.unit
def test_transform_record_accepts_largest_numeric_value() -> None:
    boundary = TransactionRecord(
        transaction_id="TXN-9997",
        account_id="ACC000001",
        txn_type="deposit",
        amount=Decimal("999999999999.99"),  # NUMERIC(14, 2) upper bound
        currency="EGP",
        txn_date=date(2026, 11, 19),
        channel="branch",
        status="posted",
    )

    row = transform_record(boundary)

    assert row["amount"] == Decimal("999999999999.99")
