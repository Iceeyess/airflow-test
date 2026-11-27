# Импортируем необходимые библиотеки
import requests as req  # для выполнения HTTP-запросов
import pandas as pd  # для обработки данных
from datetime import datetime, timedelta  # для работы с датами
import json  # для парсинга json

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
# from airflow.utils.dates import days_ago
from clickhouse_driver import Client  # для подключения к ClickHouse

# from airflow.operators.python import PythonOperator
# from airflow.utils.dates import days_ago

host = 'https://api.exchangerate.host/'
method = 'timeframe'
date_from = '2024-01-01'
date_to = '2024-01-01'
source = 'USD'
stepik_user_id = '563548983'
params = dict(access_key='043dc9dad696914726d3064e9d917294', source=source, start_date=date_from, end_date=date_to)
TABLE_NAME = 'kksuildo'
save_file_txt = 'dz_2.txt'
save_file_csv = 'dz_2.csv'

# Настройка подключения к базе данных ClickHouse
CH_CLIENT = Client(
    host='158.160.116.58',  # IP-адрес сервера ClickHouse
    user='student',  # Имя пользователя для подключения
    password='sdf4wgw3r',  # Пароль для подключения
    database='sandbox'  # База данных, к которой подключаемся
)


# Функция для извлечения данных с API Центрального банка и сохранения их в локальный файл
def extract_data(url, s_file, kwargs):
    """
    Эта функция выгружает данные по валютам, используя GET-запрос,
    и сохраняет результат в локальный файл `s_file`.
    """
    try:
        response = req.get(url, params=kwargs)
        response_txt = response.content.decode('utf-8')
    except:
        return None
    finally:
        file = open(s_file, 'w', encoding='utf-8')  # знаю, что можно с with, практикую старый метод
        file.write(response_txt)
        file.close()
    return None


# Функция для обработки данных в формате JSON и преобразования их в CSV
def transform_data(s_file, csv_file):
    """
    Эта функция обрабатывает полученные данные в формате JSON
    и преобразует их в табличном формате для дальнейшей работы.
    В конце данные записываются в CSV файл
    """
    with open(s_file, mode='r', encoding='utf-8') as file_r:
        currency_dict = json.load(file_r).get('quotes')
        with open(csv_file, mode='w', encoding='utf-8') as file:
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


# Функция для загрузки данных в ClickHouse из CSV
def upload_to_clickhouse(csv_file, table_name):
    """
    Эта функция считывает CSV файл, создает таблицу в
    базе данных ClickHouse и добавляет данные в неё
    """
    # 1. Считываем данные из файла csv.
    file = open(csv_file, mode='r', encoding='utf-8')
    fetched_file = file.readlines()
    file.close()
    # 2. Создаем таблицу с названием из вх.переменной file_name
    client = Client(
        host='51.250.117.108',  # IP-адрес сервера ClickHouse
        user='student',  # Имя пользователя для подключения
        password='dfqh89fhq8',  # Пароль для подключения
        database='sandbox'  # База данных, к которой подключаемся
    )
    client.execute(
        f"CREATE TABLE IF NOT EXISTS {table_name} (date String, currency_source String, currency String, value Float64) Engine = Log")
    # 3. Вставляем данные в таблицу.
    rows = []
    for file_line in fetched_file[1:]:
        file_line = file_line[:file_line.find('\n')]  # убираем ненужный \n в конце str obj
        file_line_list = file_line.split(';')
        rows.append((file_line_list[0], file_line_list[1], file_line_list[2], float(file_line_list[3])))
    client.execute(f"INSERT INTO {table_name} (date, currency_source, currency, value) VALUES ", rows)


with DAG(
        'axubnyx',
        schedule=timedelta(days=1),  # Запуск каждый день
        start_date=datetime(2026, 11, 25)

) as dag:
    # Операторы для выполнения шагов
    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract_data,
        op_args=[host + method, 'dz_2.txt', params]

    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform_data,
        op_kwargs={'s_file': save_file_txt, 'csv_file': save_file_csv}
    )

    upload_task = PythonOperator(
        task_id='upload_task',
        python_callable=upload_to_clickhouse,
        op_kwargs={'csv_file': save_file_csv, 'table_name': TABLE_NAME}
    )

    # Определение зависимостей между задачами
    extract_task >> transform_task >> upload_task
