from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from etl.extract import extract_batch


def test_extract_missing_file_and_directory(tmp_path: Path) -> None:
    missing_path = tmp_path / "does_not_exist.csv"
    res_missing = extract_batch(missing_path)
    assert res_missing.fatal is True
    assert res_missing.is_empty is False
    assert res_missing.error_kind == "missing_file"

    res_dir = extract_batch(tmp_path)
    assert res_dir.fatal is True
    assert res_dir.is_empty is False
    assert res_dir.error_kind == "missing_file"


def test_extract_zero_byte_file(tmp_path: Path) -> None:
    empty_file = tmp_path / "empty.csv"
    empty_file.write_bytes(b"")

    res = extract_batch(empty_file)
    assert res.fatal is False
    assert res.is_empty is True
    assert res.row_count == 0


def test_extract_header_only_file(tmp_path: Path) -> None:
    header_file = tmp_path / "header_only.csv"
    header_file.write_text(
        "transaction_id,account_id,txn_type,amount,currency,txn_date,channel,status\n",
        encoding="utf-8",
    )

    res = extract_batch(header_file)
    assert res.fatal is False
    assert res.is_empty is True
    assert res.row_count == 0
    assert res.columns == [
        "transaction_id",
        "account_id",
        "txn_type",
        "amount",
        "currency",
        "txn_date",
        "channel",
        "status",
    ]


def test_extract_valid_csv(tmp_path: Path) -> None:
    valid_file = tmp_path / "valid.csv"
    valid_file.write_text(
        "transaction_id,account_id,txn_type,amount,currency,txn_date,channel,status\n"
        "TXN-1,ACC-1,DEBIT,100.50,EGP,2026-11-27,MOBILE,COMPLETED\n"
        "TXN-2,ACC-2,CREDIT,250.00,EGP,2026-11-27,WEB,COMPLETED\n",
        encoding="utf-8",
    )

    res = extract_batch(valid_file)
    assert res.fatal is False
    assert res.is_empty is False
    assert res.row_count == 2
    assert len(res.columns) == 8
    assert res.frame.iloc[0]["transaction_id"] == "TXN-1"


def test_extract_invalid_utf8(tmp_path: Path) -> None:
    bad_utf8 = tmp_path / "bad_utf8.csv"
    bad_utf8.write_bytes(b"transaction_id,amount\n\xff\xfe\xfd,100\n")

    res = extract_batch(bad_utf8)
    assert res.fatal is True
    assert res.is_empty is False
    assert res.error_kind == "UnicodeDecodeError"


def test_extract_malformed_csv(tmp_path: Path) -> None:
    malformed = tmp_path / "malformed.csv"
    malformed.write_text(
        'transaction_id,amount\n"unclosed_quote,100\nTXN-2,200\n',
        encoding="utf-8",
    )

    res = extract_batch(malformed)
    assert res.fatal is True
    assert res.is_empty is False
    assert res.error_kind == "ParserError"


def test_extract_stat_os_error(tmp_path: Path) -> None:
    target = tmp_path / "locked.csv"
    target.write_text("col1\nval1\n", encoding="utf-8")

    with patch.object(Path, "stat", side_effect=PermissionError("Access denied")):
        res = extract_batch(target)

    assert res.fatal is True
    assert res.is_empty is False
    assert res.error_kind == "PermissionError"
