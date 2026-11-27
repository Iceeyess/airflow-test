from airflow import DAG
from datetime import timedelta, datetime
# from airflow.utils.dates import days_ago
# from airflow.operators.python_operator import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator

# Создадим объект класса DAG
dag =  DAG('dag', schedule=timedelta(days=1), start_date=datetime(2026, 11, 21))

def print_context():
    return 'Hello World'

run_this = PythonOperator(
    task_id='print_the_context',
    python_callable=print_context,
    dag=dag,
)