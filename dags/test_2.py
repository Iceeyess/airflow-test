from airflow import DAG
from datetime import timedelta, datetime
# from airflow.utils.dates import days_ago
# from airflow.operators.bash import BashOperator
from airflow.providers.standard.operators.bash import BashOperator


# Создадим объект класса DAG
dag =  DAG('dag_2', schedule=timedelta(days=1), start_date=datetime(2026, 11, 21))

t1 = BashOperator(task_id='task_1',
                  bash_command= 'cat /opt/airflow/dags/test_2.py',
                  dag=dag)

