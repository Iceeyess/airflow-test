FROM apache/airflow:3.4.0
RUN pip install --no-cache-dir clickhouse-driver==0.2.11
RUN pip install --no-cache-dir oracle-xe=latest