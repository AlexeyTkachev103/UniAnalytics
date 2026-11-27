"""Manually export configured 1C sources to private JSON files."""

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from unianalytics_etl.extract import fetch_and_save

with DAG(
    dag_id='load_1C_data_dag',
    description='Fetch configured 1C sources without updating PostgreSQL',
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=['unianalytics', 'manual'],
):
    for entity in ('students', 'employes'):
        PythonOperator(task_id=f'extract_{entity}', python_callable=fetch_and_save, op_args=[entity])
