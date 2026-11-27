"""Manually prune old exports from the configured private data directory."""

import os

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from unianalytics_etl import data_dir
from unianalytics_etl.cleanup import clean_old_files


def prune_exports(file_format):
    try:
        keep = int(os.getenv("CLEAN_FILES_COUNT", "10"))
    except ValueError:
        raise ValueError("CLEAN_FILES_COUNT must be a non-negative integer") from None
    for entity in ("students", "employes"):
        clean_old_files(data_dir() / file_format, f"{entity}_*.{file_format}", keep)


with DAG(
    dag_id="cleaner_dag",
    description="Prune old private JSON and Excel exports",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=['unianalytics', 'manual'],
) as dag:
    for file_format in ("json", "xlsx"):
        PythonOperator(
            task_id=f"clean_{file_format}_files", python_callable=prune_exports,
            op_args=[file_format],
        )
