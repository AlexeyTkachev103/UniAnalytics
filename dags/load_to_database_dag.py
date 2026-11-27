"""Manually load existing private exports and CSVs into PostgreSQL."""

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from unianalytics_etl.load import load_to_database

with DAG(
    dag_id='load_to_database',
    description='Load existing JSON exports and uploaded CSVs without fetching 1C',
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=['unianalytics', 'manual'],
):
    PythonOperator(task_id='load_postgresql', python_callable=load_to_database)
