"""Read only the columns used by the dashboard from PostgreSQL."""

import os
from contextlib import closing
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2 import sql

STUDENT_COLUMNS = (
    "Пол", "Курс", "Гражданство", "ФормаОбучения", "Специальность",
    "ОсновнойСрокОбучения",
)
EMPLOYEE_COLUMNS = (
    "ДатаРождения", "Подразделение", "Должность", "ФОТ", "ТарифнаяСтавка",
    "Надбавка", "УченаяСтепень",
)


def connect():
    file = os.environ.get("DB_PASS_FILE")
    password = Path(file).read_text().strip() if file else os.environ.get("DB_PASS")
    if not password:
        raise ValueError("DB_PASS must be set in database mode")

    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "unianalytics"),
        user=os.getenv("DB_USER", "unianalytics"),
        password=password,
        connect_timeout=5,
    )


def check_connection():
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute('SELECT 1')


def load_dashboard_data():
    with closing(connect()) as conn, conn.cursor() as cur:
        conn.set_session(readonly=True)

        def read_table(table, columns):
            cur.execute(sql.SQL("SELECT {} FROM {}").format(
                sql.SQL(", ").join(map(sql.Identifier, columns)),
                sql.Identifier(table),
            ))
            return pd.DataFrame.from_records(cur.fetchall(), columns=columns)

        return (
            read_table("students", STUDENT_COLUMNS),
            read_table("employes", EMPLOYEE_COLUMNS),
        )
