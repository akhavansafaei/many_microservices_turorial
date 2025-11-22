from kafka import KafkaProducer,KafkaConsumer
import os
import json
import threading
import time


bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
recv_topic = 'microservice_4'
ms_5_topic = 'microservice_5'
ms_6_topic = 'microservice_6'
consumer_config = {
    'bootstrap_servers': f'{bootstrap_hostname}:{bootstrap_port}',
    'auto_offset_reset': 'latest',
    'enable_auto_commit': True,
}
producer_config = {
    'bootstrap_servers': f'{bootstrap_hostname}:{bootstrap_port}',
}
consumer = KafkaConsumer(recv_topic, **consumer_config)
producer = KafkaProducer(**producer_config)

stock_last_info = {stock: {"latest_RSI": 50, "GDP_Growth_Rate": 0, "avg_sentiment": 0} for stock in ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]}


def Generate_Signals():
    while(True):
        print('Scores:')
        for stock in stock_last_info:
            stock_info = stock_last_info[stock]
            rsi = float(stock_last_info[stock]['latest_RSI'])
            gdp = float(stock_last_info[stock]['GDP_Growth_Rate'])
            sent = float(stock_last_info[stock]['avg_sentiment'])
            rsi_scale = (rsi - 50)/50
            gdp_scale = gdp/5

            calculated_average = (sent+rsi_scale+gdp_scale)/3
            print(f'Calculated Score for {stock}: {calculated_average}.')
            if calculated_average > 0.3:
                #Generate Long and send for 5 and 6
                if calculated_average > 0.7: message = 'verylong'
                else: message = 'long'
                data = {'message': message, 'stock_name': stock}
                json_data = json.dumps(data)
                producer.send(ms_5_topic, value=json_data.encode())
                producer.send(ms_6_topic, value=json_data.encode())
            elif calculated_average < -0.3:
                #Generate Short and send for 5 and 6
                if calculated_average < -0.7: message = 'veryshort'
                else: message = 'short'
                data = {'message': message, 'stock_name': stock}
                json_data = json.dumps(data)
                producer.send(ms_5_topic, value=json_data.encode())
                producer.send(ms_6_topic, value=json_data.encode())
        time.sleep(5)

my_thread = threading.Thread(target=Generate_Signals)
my_thread.start()

print('Microservice 4 is Running.')
for message in consumer:
    try:
        message_value = message.value.decode('utf-8')
        data = json.loads(message_value)
        stock_symbol = data.get('stock_symbol')
        if stock_symbol==None: print(f"Got a {data.get('data_type')}")
        else: print(f"Got a {data.get('data_type')} for {stock_symbol}")

        if data.get('data_type') == 'stock_price':
            rsi = data.get('rsi')
            stock_last_info[stock_symbol]["latest_RSI"] = rsi

        elif data.get('data_type') == 'news_sentiment':
            score = data.get('sentiment_score')
            magnitude = data.get('sentiment_magnitude')
            weighted_score = float(score) * float(magnitude)
            old_weighted_score = stock_last_info[stock_symbol]["avg_sentiment"]
            stock_last_info[stock_symbol]["avg_sentiment"] = 0.75 * weighted_score + 0.25 * old_weighted_score

        elif data.get('data_type') == 'economic_indicator':
            GDP = data.get('value')
            for stock in stock_last_info:
                stock_last_info[stock]["GDP_Growth_Rate"] = GDP

    except json.JSONDecodeError as e:
        print(f"Error decoding JSON: {e}")
    except Exception as e:
        print(f"Error processing message: {e}")