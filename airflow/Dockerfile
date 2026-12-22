FROM apache/airflow:2.11.2-python3.11
# Dependencies baked into the image (not pip-installed on every start).
# `requests` already ships with Airflow.
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
