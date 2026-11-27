"""Load allowlisted analytic fields from private JSON and manual CSV files."""

import csv
import json
import logging
import os
from contextlib import closing
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from unianalytics_etl import data_dir
from unianalytics_etl.schema import PERSON_KEY, TABLES

logger = logging.getLogger(__name__)


def csv_rows(path):
    if path.is_file():
        with path.open(encoding="utf-8-sig", newline="") as stream:
            yield from csv.DictReader(stream)


def normalize_value(value, column_type):
    if column_type == "DATE":
        return date.fromisoformat(str(value)[:10])
    if column_type == "NUMERIC":
        number = Decimal(str(value))
        if not number.is_finite():
            raise ValueError("Expected a finite number")
        return number
    if not isinstance(value, (str, int, float, bool)):
        raise ValueError("Expected a scalar value")
    return str(value)


def load_rows(root, entity):
    columns = TABLES[entity]
    by_key = {}

    def merge(rows, *, csv_input=False):
        for row in rows:
            key = str(UUID(row[PERSON_KEY]))
            record = by_key.setdefault(key, {PERSON_KEY: key})
            for column, column_type in columns.items():
                value = row.get(column)
                if column == PERSON_KEY or value is None:
                    continue
                if value == "" and (csv_input or column_type != "TEXT"):
                    continue
                record[column] = normalize_value(value, column_type)

    try:
        for path in sorted((root / "json").glob(f"{entity}_*.json")):
            with path.open(encoding="utf-8") as stream:
                rows = json.load(stream)
            if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
                raise ValueError("Expected a list of records")
            merge(rows)
        manual = root / "hand_load"
        merge(csv_rows(manual / f"{entity}_load.csv"), csv_input=True)
        delete_keys = {str(UUID(row[PERSON_KEY])) for row in csv_rows(manual / f"{entity}_delete.csv")}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, InvalidOperation, csv.Error):
        raise ValueError(f"Invalid {entity} input; check the file format and required source keys") from None

    values = [tuple(row.get(col) for col in columns) for key, row in by_key.items() if key not in delete_keys]
    return values, sorted(delete_keys)


def write_table(cur, entity, values, delete_keys):
    table = sql.Identifier(entity)
    key_column = sql.Identifier(PERSON_KEY)
    columns = TABLES[entity]
    fields = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(column), sql.SQL(column_type))
        for column, column_type in columns.items()
    )
    cur.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(table, fields))
    if values:
        updates = sql.SQL(", ").join(
            sql.SQL("{col} = COALESCE(EXCLUDED.{col}, {table}.{col})").format(
                col=sql.Identifier(column), table=table,
            ) for column in columns if column != PERSON_KEY
        )
        execute_values(cur, sql.SQL(
            "INSERT INTO {table} ({fields}) VALUES %s "
            "ON CONFLICT ({key}) DO UPDATE SET {updates}"
        ).format(
            table=table, fields=sql.SQL(", ").join(map(sql.Identifier, columns)),
            key=key_column, updates=updates,
        ), values)
    if delete_keys:
        cur.execute(sql.SQL("DELETE FROM {} WHERE {} = ANY(%s::uuid[])").format(table, key_column), (delete_keys,))


def load_to_database():
    file = os.environ.get("DB_PASS_FILE")
    password = Path(file).read_text().strip() if file else os.environ.get("DB_PASS")
    if not password:
        raise ValueError("DB_PASS must be set for the ETL loader")
    rows = {entity: load_rows(data_dir(), entity) for entity in TABLES}
    try:
        with closing(psycopg2.connect(
            host=os.getenv("DB_HOST", "localhost"),
            port=os.getenv("DB_PORT", "5432"),
            dbname=os.getenv("DB_NAME", "unianalytics"),
            user=os.getenv("DB_USER", "unianalytics"),
            password=password,
            connect_timeout=5,
        )) as conn, conn, conn.cursor() as cur:
            for entity, (values, delete_keys) in rows.items():
                write_table(cur, entity, values, delete_keys)
    except psycopg2.Error:
        raise RuntimeError("ETL database operation failed; check the connection and schema") from None
    logger.info("ETL database load completed.")
