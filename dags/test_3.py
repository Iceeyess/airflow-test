# import requests as req
#
#
# host = 'https://api.exchangerate.host/'
# method = 'timeframe'
# date_from = '2023-01-01'
# date_to = '2023-01-01'
source = 'USD'
# stepik_user_id = '563548983'
# params = dict(access_key='043dc9dad696914726d3064e9d917294', source=source, start_date=date_from, end_date=date_to)
# TABLE_NAME = stepik_user_id + '_dz2_exchange_rates'
#
#
# # Функция для извлечения данных с API Центрального банка и сохранения их в локальный файл
# def extract_data(url, s_file, **kwargs):
#     """
#     Эта функция выгружает данные по валютам, используя GET-запрос,
#     и сохраняет результат в локальный файл `s_file`.
#     """
#     try:
#         response = req.get(url, params=kwargs)
#         response_txt = response.content.decode('utf-8')
#     except:
#         return None
#     finally:
#         file = open(s_file, 'w', encoding='utf-8')  # знаю, что можно с with, практикую старый метод
#         file.write(response_txt)
#         file.close()
#     return None

def transform_data(s_file, csv_file, **kwargs):
    """
    Эта функция обрабатывает полученные данные в формате JSON
    и преобразует их в табличном формате для дальнейшей работы.
    В конце данные записываются в CSV файл
    """
    import json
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


# extract_data(host + method, 'dz_2.txt', **params)
transform_data('dz_2.txt', 'dz_2.csv')