"""Single import DAG: optional 1C extraction, then load JSON and CSVs."""

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, get_current_context

from unianalytics_etl.extract import fetch_and_save
from unianalytics_etl.load import load_to_database


def extract_if_requested(entity):
    if get_current_context()['dag_run'].conf.get('include_1c') is True:
        fetch_and_save(entity)


with DAG(
    dag_id='unianalytics_import',
    description='Run the Manager import: optionally fetch 1C, then load PostgreSQL',
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=['unianalytics', 'manager'],
):
    load = PythonOperator(task_id='load_postgresql', python_callable=load_to_database)
    for source in ('students', 'employes'):
        PythonOperator(task_id=f'extract_{source}', python_callable=extract_if_requested,
                       op_args=[source]) >> load
