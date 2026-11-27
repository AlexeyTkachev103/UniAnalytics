import csv
import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
from openpyxl import load_workbook

from unianalytics_etl.cleanup import clean_old_files
from unianalytics_etl.extract import fetch_and_save, get_pages, write_export
from unianalytics_etl.load import load_rows
from unianalytics_etl.schema import PERSON_KEY, TABLES

ID_1 = "00000000-0000-4000-8000-000000000001"
ID_2 = "00000000-0000-4000-8000-000000000002"


def test_unpaged_extraction_filters_rows_and_exported_fields(monkeypatch, tmp_path):
    monkeypatch.setenv("UNI_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("ODATA_1C_URL", "https://example.invalid/students")
    monkeypatch.setenv("ODATA_1C_LOGIN", "test-user")
    monkeypatch.setenv("ODATA_1C_PASSWORD", "synthetic-test-only")
    monkeypatch.setenv("STUDENTS_DATA_FROM", "2030-01-01")
    monkeypatch.setenv("STUDENTS_DATA_TO", "")
    response = Mock(status_code=200)
    response.json.return_value = {"value": [
        {PERSON_KEY: ID_1, "Курс": "2", "Период": "2030-01-01T00:00:00", "Имя": "omit me"},
        {PERSON_KEY: ID_2, "Курс": "1", "Период": "2029-12-31"},
    ]}
    request = Mock(return_value=response)
    monkeypatch.setattr("unianalytics_etl.extract.requests.get", request)

    fetch_and_save("students")

    path, = (tmp_path / "json").glob("*.json")
    assert json.loads(path.read_text(encoding="utf-8")) == [{PERSON_KEY: ID_1, "Курс": "2"}]
    assert path.stat().st_mode & 0o077 == 0
    request.assert_called_once()
    assert request.call_args.kwargs["params"] == {"$format": "json"}
    assert request.call_args.kwargs["allow_redirects"] is False


def test_pagination_uses_actual_sizes(monkeypatch):
    first = Mock(status_code=200)
    first.json.return_value = {"value": [{"a": 1}]}
    second = Mock(status_code=200)
    second.json.return_value = {"value": [{"a": 2}, {"a": 3}]}
    end = Mock(status_code=200)
    end.json.return_value = {"value": []}
    request = Mock(side_effect=[first, second, end])
    monkeypatch.setattr("unianalytics_etl.extract.requests.get", request)

    assert list(get_pages("https://example.invalid/odata", None, 2)) == [[{"a": 1}], [{"a": 2}, {"a": 3}]]
    assert [call.kwargs["params"]["$skip"] for call in request.call_args_list] == [0, 1, 3]


def test_upstream_error_omits_response_body(monkeypatch):
    response = Mock(status_code=403, text="private details")
    monkeypatch.setattr("unianalytics_etl.extract.requests.get", Mock(return_value=response))
    with pytest.raises(RuntimeError, match="^1C OData returned HTTP 403$"):
        list(get_pages("https://example.invalid/odata", None, 0))


def test_excel_strings_remain_literal(tmp_path):
    path = tmp_path / "test.xlsx"
    write_export(path, [{"Course": "=1+2"}], ["Course"])
    sheet = load_workbook(path).active
    assert sheet["A2"].value == "=1+2"
    assert sheet["A2"].data_type == "s"


def test_loader_merges_fields_and_honors_deletions(tmp_path):
    folder = tmp_path / "json"
    folder.mkdir()
    (folder / "students_01.json").write_text(json.dumps([
        {PERSON_KEY: ID_1, "Курс": "1", "ОсновнойСрокОбучения": 4.5},
        {PERSON_KEY: ID_2, "Курс": "2"},
    ]), encoding="utf-8")
    (folder / "students_02.json").write_text(json.dumps([{PERSON_KEY: ID_1, "Курс": "2"}]), encoding="utf-8")
    manual = tmp_path / "hand_load"
    manual.mkdir()
    (manual / "students_load.csv").write_text(f"{PERSON_KEY},Курс\n{ID_1},3\n", encoding="utf-8")
    (manual / "students_delete.csv").write_text(f"{PERSON_KEY}\n{ID_2}\n", encoding="utf-8")

    [row], deletes = load_rows(tmp_path, "students")
    record = dict(zip(TABLES["students"], row, strict=True))
    assert record[PERSON_KEY] == ID_1
    assert record["Курс"] == "3"
    assert record["ОсновнойСрокОбучения"] == Decimal("4.5")
    assert deletes == [ID_2]


@pytest.mark.parametrize("entity", TABLES)
def test_hand_load_templates_match_import_schema(tmp_path, entity):
    examples = Path(__file__).resolve().parents[1] / "examples" / "hand_load"
    hand_load = tmp_path / "hand_load"
    hand_load.mkdir()
    for action, headers in (("load", list(TABLES[entity])), ("delete", [PERSON_KEY])):
        filename = f"{entity}_{action}.csv"
        example = examples / f"{filename}.example"
        with example.open(encoding="utf-8", newline="") as stream:
            assert next(csv.reader(stream)) == headers
        (hand_load / filename).write_bytes(example.read_bytes())

    rows, deletes = load_rows(tmp_path, entity)
    assert rows
    assert all(all(value is not None for value in row) for row in rows)
    assert not deletes


def test_retention_requires_no_existing_directory(tmp_path):
    clean_old_files(tmp_path / "missing", "students_*.json", 10)
    remove = tmp_path / "students_old.json"
    keep = tmp_path / "unrelated.json"
    remove.touch()
    keep.touch()
    clean_old_files(tmp_path, "students_*.json", 0)
    assert not remove.exists()
    assert keep.exists()
