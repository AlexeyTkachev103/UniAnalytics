FROM python:3.12-slim AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

FROM base AS dashboard
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py database.py i18n.py ./
COPY static/css/style.css static/css/manager.css static/css/
COPY templates/index.html templates/language_toggle.html templates/
USER 10001:10001
CMD ["gunicorn", "--no-control-socket", "--bind=0.0.0.0:5000", "app:app"]

FROM base AS manager
COPY private_requirements.txt .
RUN pip install --no-cache-dir -r private_requirements.txt Flask==3.1.3 gunicorn==27.0.1 psycopg2-binary==2.9.13 requests==2.34.2
COPY manager.py vault.py i18n.py ./
COPY templates/manager*.html templates/language_toggle.html templates/
COPY static/css/manager.css static/css/manager.css
COPY static/js/credentials.js static/js/credentials.js
COPY dags/unianalytics_etl/ dags/unianalytics_etl/
COPY examples/hand_load/ examples/hand_load/
ENV PYTHONPATH=/app/dags
USER 10001:10001
CMD ["gunicorn", "--no-control-socket", "--bind=0.0.0.0:8000", "--threads=4", "manager:create_app()"]
