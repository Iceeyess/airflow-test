from airflow import DAG
from datetime import timedelta, datetime
# from airflow.utils.dates import days_ago
from airflow.providers.standard.operators.empty import EmptyOperator
# from airflow.operators.dummy_operator import DummyOperator


# dag = DAG('nptjsr',schedule_interval='@daily', start_date=days_ago(1))
dag = DAG('nptjsr',schedule=timedelta(days=1), start_date=datetime.now() - timedelta(days=1))

# t1 = DummyOperator(task_id='task_1', dag=dag)
# t2 = DummyOperator(task_id='task_2',dag=dag)
# t3 = DummyOperator(task_id='task_3',dag=dag)
# t4 = DummyOperator(task_id='task_4',dag=dag)
# t5 = DummyOperator(task_id='task_5',dag=dag)
# t6 = DummyOperator(task_id='task_6',dag=dag)
# t7 = DummyOperator(task_id='task_7',dag=dag)

t1 = EmptyOperator(task_id='task_1', dag=dag)
t2 = EmptyOperator(task_id='task_2',dag=dag)
t3 = EmptyOperator(task_id='task_3',dag=dag)
t4 = EmptyOperator(task_id='task_4',dag=dag)
t5 = EmptyOperator(task_id='task_5',dag=dag)
t6 = EmptyOperator(task_id='task_6',dag=dag)
t7 = EmptyOperator(task_id='task_7',dag=dag)

t7 << t5 << [t1, t2]
[t2, t4] >> t6 >> t7
t3 >> t6
t7 << t4
t3 >> t6