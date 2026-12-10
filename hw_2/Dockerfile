FROM apache/airflow:2.10.5-python3.11

# dbt gets its own virtualenv: its pins conflict with the Airflow constraints file
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
