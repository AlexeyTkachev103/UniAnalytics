from unittest.mock import MagicMock

import pytest

import database


def test_database_password_is_required(monkeypatch):
    monkeypatch.delenv("DB_PASS", raising=False)
    with pytest.raises(ValueError, match="DB_PASS must be set"):
        database.load_dashboard_data()


def test_database_reader_uses_explicit_analytic_columns(monkeypatch):
    monkeypatch.setenv("DB_PASS", "synthetic-test-only")
    connect = MagicMock()
    monkeypatch.setattr(database.psycopg2, "connect", connect)
    conn = connect.return_value
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []

    students, employees = database.load_dashboard_data()

    assert list(students.columns) == list(database.STUDENT_COLUMNS)
    assert list(employees.columns) == list(database.EMPLOYEE_COLUMNS)
    assert cursor.execute.call_count == 2
    for call in cursor.execute.call_args_list:
        statement = repr(call.args[0])
        assert "SELECT *" not in statement
        assert "ФизическоеЛицо_Key" not in statement
    conn.close.assert_called_once()
