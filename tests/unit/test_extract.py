from __future__ import annotations

from pathlib import Path

import pytest

from etl.extract import extract_batch


@pytest.mark.unit
def test_extract_missing_file_and_directory(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.csv"
    res_missing = extract_batch(missing)
    assert res_missing.fatal is True
    assert res_missing.is_empty is False
    assert res_missing.error is not None
    assert res_missing.error_kind == "missing_file"
    assert res_missing.row_count == 0
    assert res_missing.columns == []

    res_dir = extract_batch(tmp_path)
    assert res_dir.fatal is True
    assert res_dir.is_empty is False
    assert res_dir.error is not None
    assert res_dir.error_kind == "missing_file"


@pytest.mark.unit
def test_extract_zero_byte_file(tmp_path: Path) -> None:
    empty_file = tmp_path / "empty.csv"
    empty_file.write_bytes(b"")

    res = extract_batch(empty_file)
    assert res.fatal is False
    assert res.is_empty is True
    assert res.row_count == 0
    assert res.columns == []
    assert res.error is None


@pytest.mark.unit
def test_extract_header_only_file(tmp_path: Path) -> None:
    header_only = tmp_path / "header_only.csv"
    header_only.write_text("id,name,score\n", encoding="utf-8")

    res = extract_batch(header_only)
    assert res.fatal is False
    assert res.is_empty is True
    assert res.row_count == 0
    assert res.columns == ["id", "name", "score"]
    assert res.error is None


@pytest.mark.unit
def test_extract_valid_csv(tmp_path: Path) -> None:
    valid_csv = tmp_path / "valid.csv"
    valid_csv.write_text("id,name,score\n1,Alice,95\n2,Bob,\n", encoding="utf-8")

    res = extract_batch(valid_csv)
    assert res.fatal is False
    assert res.is_empty is False
    assert res.row_count == 2
    assert res.columns == ["id", "name", "score"]
    assert res.error is None
    assert list(res.frame["name"]) == ["Alice", "Bob"]
    assert res.frame.loc[1, "score"] == ""


@pytest.mark.unit
def test_extract_invalid_utf8(tmp_path: Path) -> None:
    bad_utf8 = tmp_path / "bad_utf8.csv"
    bad_utf8.write_bytes(b"id,name\n1,\xff\xfe\xfd\n")

    res = extract_batch(bad_utf8)
    assert res.fatal is True
    assert res.is_empty is False
    assert res.error is not None
    assert res.error_kind == "UnicodeDecodeError"


@pytest.mark.unit
def test_extract_malformed_csv(tmp_path: Path) -> None:
    malformed = tmp_path / "malformed.csv"
    malformed.write_text('id,name\n1,"unterminated quote\n2,ok\n', encoding="utf-8")

    res = extract_batch(malformed)
    assert res.fatal is True
    assert res.is_empty is False
    assert res.error is not None
    assert res.error_kind == "ParserError"


@pytest.mark.unit
def test_extract_stat_os_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sample = tmp_path / "sample.csv"
    sample.write_text("id,name\n1,Alice\n", encoding="utf-8")

    def raise_os_error(self: Path, *args: object, **kwargs: object) -> object:
        raise PermissionError("Access denied")

    monkeypatch.setattr(Path, "stat", raise_os_error)

    res = extract_batch(sample)
    assert res.fatal is True
    assert res.is_empty is False
    assert res.error == "Access denied"
    assert res.error_kind == "PermissionError"
