from kafka import KafkaProducer,KafkaConsumer
import os
import json
import threading
from datetime import datetime, timedelta
import time


bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
recv_topic = 'microservice_5'
ms_9_topic = 'microservice_9'


stocks = ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]
last_positions = {stock: {"status": "DoNothing", "last_edited": datetime.now().strftime("%Y-%m-%d %H:%M:%S")} for stock in stocks}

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

def update_last_positions():
    while True:
        print('Status of each symbol:')
        for stock, data in last_positions.items():
            print(f"{stock}: {data['status']}")
            if data['status'] != 'DoNothing':
                last_edited_time = datetime.strptime(data['last_edited'], "%Y-%m-%d %H:%M:%S")
                current_time = datetime.now()
                # Check if the status has not changed for 30 seconds
                time_difference = current_time - last_edited_time
                time_difference_in_seconds = time_difference.total_seconds()

                if time_difference_in_seconds > 30:
                    # Update status to 'DoNothing'
                    last_positions[stock]['status'] = 'DoNothing'
                    print(f"Changed status of {stock} to 'DoNothing' at {current_time}")
                    print(f"Time difference: {time_difference_in_seconds} seconds")
        # Sleep for 1 second before the next check
        time.sleep(5)

update_thread = threading.Thread(target=update_last_positions)
update_thread.start()

print('Microservice 5 is Running.')
for message in consumer:
    json_data = message.value.decode('utf-8')
    data = json.loads(json_data)
    received_message = data['message']
    stock_name = data['stock_name']

    if received_message == 'verylong':
        if last_positions[stock_name]['status'] != 'verylong':
            # Update status in last_positions
            last_positions[stock_name]['status'] = 'verylong'
            last_positions[stock_name]['last_edited'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            producer.send(ms_9_topic, key=stock_name.encode(), value=json_data.encode())

    elif received_message == 'long':
        if last_positions[stock_name]['status'] != 'long':
            # Update status in last_positions
            last_positions[stock_name]['status'] = 'long'
            last_positions[stock_name]['last_edited'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            producer.send(ms_9_topic, key=stock_name.encode(), value=json_data.encode())

    elif received_message == 'veryshort':
        if last_positions[stock_name]['status'] != 'veryshort':
            # Update status in last_positions
            last_positions[stock_name]['status'] = 'veryshort'
            last_positions[stock_name]['last_edited'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            producer.send(ms_9_topic, key=stock_name.encode(), value=json_data.encode())

    elif received_message == 'short':
        if last_positions[stock_name]['status'] != 'short':
            # Update status in last_positions
            last_positions[stock_name]['status'] = 'short'
            last_positions[stock_name]['last_edited'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            producer.send(ms_9_topic, key=stock_name.encode(), value=json_data.encode())
    else:
        print(f"Received a message: {received_message}, but it doesn't match 'long' or 'short.'")
