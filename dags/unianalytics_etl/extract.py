"""Fetch approved fields from configured 1C OData catalogs."""

import json
import logging
import os
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

import requests
from openpyxl import Workbook
from requests.auth import HTTPBasicAuth

from unianalytics_etl import data_dir
from unianalytics_etl.schema import TABLES

logger = logging.getLogger(__name__)

SOURCE_SETTINGS = {
    "students": ("ODATA_1C", "STUDENTS_DATA", "STUDENTS", "STUDENT_DATE_FIELD", "Период"),
    "employes": ("ODATA_1C_ZKGU", "EMPLOYES_DATA_LOAD", "EMPLOYES", "EMPLOYES_DATE_FIELD", "Дата"),
}


def get_pages(url, auth, batch_size):
    skip = 0
    previous_page = None
    while True:
        params = {"$format": "json"}
        if batch_size:
            params.update({"$top": batch_size, "$skip": skip})
        try:
            response = requests.get(
                url, params=params, headers={"Accept": "application/json"},
                auth=auth, timeout=(5, 60), allow_redirects=False,
            )
        except requests.RequestException:
            raise RuntimeError("1C OData request failed") from None
        if response.status_code != 200:
            raise RuntimeError(f"1C OData returned HTTP {response.status_code}")
        try:
            payload = response.json()
        except ValueError:
            raise RuntimeError("Invalid JSON from 1C OData") from None
        records = payload.get("value") if isinstance(payload, dict) else None
        if not isinstance(records, list) or not all(isinstance(row, dict) for row in records):
            raise RuntimeError("1C OData response has no valid record collection")
        if not batch_size and any(payload.get(key) for key in ("@odata.nextLink", "odata.nextLink")):
            raise RuntimeError("1C OData returned a paginated response; configure a positive batch size")
        if not records:
            return
        if records == previous_page:
            raise RuntimeError("1C OData repeated a page; check pagination support")
        yield records
        if not batch_size:
            return
        previous_page = records
        skip += len(records)


def in_date_range(row, date_field, date_from, date_to):
    if not (date_from or date_to):
        return True
    value = row.get(date_field)
    if not isinstance(value, str):
        return False
    try:
        record_date = date.fromisoformat(value[:10])
    except ValueError:
        return False
    return (not date_from or record_date >= date_from) and (not date_to or record_date <= date_to)


def write_export(path, rows, columns):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    binary = path.suffix == ".xlsx"
    with NamedTemporaryFile(
        mode="wb" if binary else "w", encoding=None if binary else "utf-8",
        dir=path.parent, delete_on_close=False,
    ) as temp:
        if binary:
            workbook = Workbook()
            sheet = workbook.active
            sheet.append(list(columns))
            for row_num, row in enumerate(rows, start=2):
                for col_num, column in enumerate(columns, start=1):
                    value = row.get(column)
                    cell = sheet.cell(row_num, col_num, value)
                    if isinstance(value, str):
                        cell.data_type = "s"  # Never serialize source strings as formulas.
            workbook.save(temp)
        else:
            json.dump(rows, temp, ensure_ascii=False, indent=2)
        temp.close()
        Path(temp.name).replace(path)


def fetch_and_save(entity):
    source, date_prefix, settings, field, default_field = SOURCE_SETTINGS[entity]
    source_file = os.getenv("UNI_SOURCE_FILE")
    if source_file:
        settings_doc = json.loads(Path(source_file).read_text()).get(entity, {})
        url, login, password = (settings_doc.get(key, "") for key in ("url", "login", "password"))
    else:
        url, login, password = (os.getenv(f"{source}_{key}", "") for key in ("URL", "LOGIN", "PASSWORD"))
    if not any((url, login, password)):
        logger.info("No 1C source configured for %s; skipping extraction.", entity)
        return
    try:
        endpoint = urlsplit(url)
    except ValueError:
        raise ValueError(f"Invalid 1C endpoint for {entity}") from None
    if not (endpoint.scheme == "https" and endpoint.hostname and login and password) or endpoint.username is not None:
        raise ValueError(f"Configure a HTTPS endpoint and separate 1C credentials for {entity}")

    try:
        batch_size = int(os.getenv(f"{settings}_TOP", "0"))
        start, end = (os.getenv(f"{date_prefix}_{bound}") for bound in ("FROM", "TO"))
        date_from = date.fromisoformat(start) if start else None
        date_to = date.fromisoformat(end) if end else None
    except ValueError:
        raise ValueError(f"Invalid date or batch size configuration for {entity}") from None
    if batch_size < 0 or (date_from and date_to and date_from > date_to):
        raise ValueError(f"Invalid date range or batch size for {entity}")
    date_field = os.getenv(field, default_field)
    save_json = os.getenv(f"{settings}_UPLOAD_JSON", "Y").upper() == "Y"
    save_xlsx = os.getenv(f"{settings}_UPLOAD_EXEL", "N").upper() == "Y"
    if not (save_json or save_xlsx):
        return

    exported = 0
    columns = TABLES[entity]
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    for batch, page in enumerate(get_pages(url, HTTPBasicAuth(login, password), batch_size), start=1):
        rows = [
            {key: row[key] for key in columns if key in row}
            for row in page if in_date_range(row, date_field, date_from, date_to)
        ]
        if rows:
            stem = f"{entity}_{stamp}_{batch:05d}"
            if save_json:
                write_export(data_dir() / "json" / f"{stem}.json", rows, columns)
            if save_xlsx:
                write_export(data_dir() / "xlsx" / f"{stem}.xlsx", rows, columns)
            exported += len(rows)
    logger.info("Exported %d %s records.", exported, entity)
