import requests as req
import json
from clickhouse_driver import Client

# Библиотеки для работы с Airflow
from airflow import DAG
# from airflow.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta


host = 'https://api.exchangerate.host/'
method = 'timeframe'
date_from = '2023-01-01'
date_to = '2023-01-01'
source = 'USD'
params = dict(access_key='043dc9dad696914726d3064e9d917294', source=source, start_date=date_from, end_date=date_to)
file_name = 'exchangerate.txt'
stepik_profile_num = str(563548983)
table_name = stepik_profile_num + '_dz1_exchange_rates'


def get_exchange_rate(url: str, parameters: dict) -> str | None:
    """получает данные от API с курсами валют, на выходе возвращает текст JSON или пусто, если ошибка"""
    try:
        response = req.get(url, params=parameters)
        response_txt = response.content.decode('utf-8')
    except:
        return None
    return response_txt


def save_to_file(response: str | None, file_name: str) -> None:
    """Сохраняет данные строки ответа формата JSON в файл csv с UTF-8 format"""
    if not response:
        return None
    file = open(file_name, 'w', encoding='utf-8')  # знаю, что можно с with, практикую старый метод
    currency_dict = json.loads(response).get('quotes')
    date_keys = currency_dict.keys()
    file_headers = ['date', 'currency_source', 'currency', 'value']
    file.write(';'.join(file_headers))
    file.write('\n')
    for key in date_keys:
        for curr_name, value in currency_dict[key].items():
            value = str(value)
            file.write(key + ';')
            file.write(source + ';')
            # Пример, срезом берем из USDAED кусок AED выражения и, так везде.
            file.write(curr_name[curr_name.find(source) + len(source):] + ';')
            file.write(value + '\n')
    file.close()


def upload_to_clickhouse(file_name: str, table_name: str) -> None:
    # 1. Считываем данные из файла csv.
    file = open(file_name, mode='r', encoding='utf-8')
    fetched_file = file.readlines()
    file.close()
    # 2. Создаем таблицу с названием из вх.переменной file_name
    client = Client(
        host='51.250.117.108',  # IP-адрес сервера ClickHouse
        user='student',  # Имя пользователя для подключения
        password='dfqh89fhq8',  # Пароль для подключения
        database='sandbox'  # База данных, к которой подключаемся
    )
    client.execute(f"CREATE TABLE IF NOT EXISTS {table_name} (date String, currency_source String, currency String, value Float64) Engine = Log")
    # 3. Вставляем данные в таблицу.
    rows = []
    for file_line in fetched_file[1:]:
        file_line = file_line[:file_line.find('\n')] # убираем ненужный \n в конце str obj
        file_line_list = file_line.split(';')
        rows.append((file_line_list[0], file_line_list[1], file_line_list[2], float(file_line_list[3])))
    client.execute(f"INSERT INTO {table_name} (date, currency_source, currency, value) VALUES ", rows)

dag = DAG(
    '0_Examples_3_1_1_ETL_1',
    schedule='@daily',
    start_date=datetime.now() - timedelta(days=1),
    tags=['examples']
)

task_extractor = PythonOperator(
    task_id='get_exchange_rate',
    python_callable=get_exchange_rate,
    op_args=[host + method, params],
    dag=dag
)
task_transform = PythonOperator(
    task_id='save_to_file',
    python_callable=save_to_file,
    op_kwargs={'response': task_extractor.output, 'file_name': file_name},
    dag=dag
)

task_upload = PythonOperator(
    task_id='upload_to_clickhouse',
    python_callable=upload_to_clickhouse,
    op_args=[file_name, table_name],
    dag=dag
)
task_extractor >> task_transform >> task_upload
