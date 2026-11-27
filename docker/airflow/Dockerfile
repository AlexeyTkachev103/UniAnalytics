FROM apache/airflow:3.4.0-python3.12
COPY --chown=airflow:root requirements.txt /tmp/unianalytics-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-fab==3.10.2 -r /tmp/unianalytics-requirements.txt
COPY --chown=airflow:root bootstrap.py /opt/airflow/bootstrap.py
RUN mkdir -p /opt/airflow/private-data
