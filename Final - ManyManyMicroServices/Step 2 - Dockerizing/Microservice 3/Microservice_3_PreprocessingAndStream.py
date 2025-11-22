from kafka import KafkaProducer,KafkaConsumer
import os
import json
import threading
import time
import numpy as np
import requests

#Kafka Settings
bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
ms_8_addr = os.environ.get('MICROSERVICE_8_HOSTNAME', '127.0.0.1')
ms_8_port = os.environ.get('MICROSERVICE_8_FLASK_PORT', '5000')

recv_topic = 'validated_data'
ms_4_topic = 'microservice_4'
ms_6_topic = 'microservice_6'
ms_8_topic = 'microservice_8'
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


stock_prices = {stock: [] for stock in ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]}

initial_stock_symbols = ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]
for stock_symbol in initial_stock_symbols:
    url = f'http://{ms_8_addr}:{ms_8_port}/get_data?stock={stock_symbol}'
    response = requests.get(url)
    if response.status_code == 200:
        stock_data = response.json()[::-1]
        stock_prices[stock_symbol] = stock_data
        print(f"Loaded last 30 candles from microservice_8 (mongo) for {stock_symbol}.")
    else:
        print(f"Error fetching initial data for {stock_symbol} from microservice_8 (mongo). Run microservice_8 or we will run microservice_3 with empty data. (which is ok)")

def add_price(stock, price_data):
    if len(stock_prices[stock]) > 30:
        last_30_prices = stock_prices[stock][-30:]
        
        # Calculate SMA (Simple Moving Average)
        closing_prices = [price['closing_price'] for price in last_30_prices]
        sma = np.mean(closing_prices)
        
        # Calculate EMA (Exponential Moving Average)
        alpha = 2 / (30 + 1)
        ema = closing_prices[-1]
        for i in range(1, 30):
            ema = alpha * closing_prices[-i] + (1 - alpha) * ema
        
        # Calculate RSI (Relative Strength Index)
        price_changes = np.diff(closing_prices)
        gains = np.maximum(0, price_changes)
        losses = np.maximum(0, -price_changes)
        
        avg_gain = np.mean(gains)
        avg_loss = np.mean(losses)
        
        if avg_loss == 0:
            rs = np.inf
        else:
            rs = avg_gain / avg_loss
        
        rsi = 100 - (100 / (1 + rs))
        price_data['sma'] = sma
        price_data['ema'] = ema
        price_data['rsi'] = rsi
    else:
        price_data['sma'] = 1000
        price_data['ema'] = 1000
        price_data['rsi'] = 50
    stock_prices[stock].append(price_data)
    # Ensure the list doesn't exceed 200 entries
    if len(stock_prices[stock]) > 200:
        stock_prices[stock] = stock_prices[stock][-200:]
    return price_data


def Test():
    i = 0
    while(True):
        print(f"Last Calculates for SMA, EMA and RSI on Iteration: {i + 1}")
        print("*" * 20)
        for stock, prices in stock_prices.items():
            if prices:
                latest_price = prices[-1]
                print(f"Stock: {stock}, Latest SMA: {latest_price['sma']}, Latest EMA: {latest_price['ema']}, Latest RSI: {latest_price['rsi']}")
        print("*" * 20)
        time.sleep(5)
        i = i + 1

my_thread = threading.Thread(target=Test)
my_thread.start()

print('Microservice 3 is Running.')
for message in consumer:
    try:
        message_value = message.value.decode('utf-8')
        data = json.loads(message_value)
        if data.get('data_type') == 'stock_price':
            #Send it for Microservice 4 and 6 and 8.
            stock_symbol = data.get('stock_symbol')
            new_data = add_price(stock_symbol, data)
            print(f"Received stock_price data for {stock_symbol}.")
            json_data = json.dumps(new_data).encode('utf-8')
            producer.send(ms_4_topic, value=json_data)
            producer.send(ms_8_topic, value=json_data)
            producer.send(ms_6_topic, value=json_data)
        elif data.get('data_type') == 'order_book':
            #Send it for Microservice 6.
            print('6.')
        elif data.get('data_type') == 'news_sentiment':
            #Send it for Microservice 4 and 6.
            json_data = json.dumps(data).encode('utf-8')
            producer.send(ms_4_topic, value=json_data)
            print('6.')
        elif data.get('data_type') == 'market_data':
            #Send it for Microservice 6.
            print('6.')
        elif data.get('data_type') == 'economic_indicator':
            #Send it for Microservice 4 and 6.
            json_data = json.dumps(data).encode('utf-8')
            producer.send(ms_4_topic, value=json_data)
            print('6.')


    except json.JSONDecodeError as e:
        print(f"Error decoding JSON: {e}")
    except Exception as e:
        print(f"Error processing message: {e}")