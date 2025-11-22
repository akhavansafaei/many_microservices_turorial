from flask import Flask, request, jsonify
from kafka import KafkaProducer,KafkaConsumer
from pymongo import MongoClient
import json
import os
import time
import threading

bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
mongo_hostname = os.environ.get('MY_MONGO_HOSTNAME', '127.0.0.1')
mongo_port = os.environ.get('MY_MONGO_PORT', '27017')

recv_topic = 'microservice_8'
ms_9_topic = 'microservice_9'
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

client = MongoClient(f'mongodb://{mongo_hostname}:{mongo_port}/')
db = client['streaming_data_db']
table_name = 'MicroService8'
#first, check if table_name exists in mongo. if it does not exists, create it based on our needs.
if table_name not in db.list_collection_names():
    db.create_collection(table_name)
collection = db[table_name]

def process_and_save_data(message):
    try:
        received_data = json.loads(message.value.decode('utf-8'))
        collection.insert_one(received_data)
        print("Data saved to MongoDB:", received_data)

    except json.JSONDecodeError as e:
        print(f"Error decoding JSON: {e}")
    except Exception as e:
        print(f"Error processing and saving data: {e}")

app = Flask(__name__)

@app.route('/get_data', methods=['GET'])
def get_data():
    stock_symbol = request.args.get('stock')
    data_for_symbol = collection.find({"stock_symbol": stock_symbol}).sort("timestamp", -1).limit(30)
    response_data = [{key: value for key, value in data.items() if key != '_id'} for data in data_for_symbol]
    return jsonify(response_data)

def run_flask_app():
    app.run(host='0.0.0.0', port=5000)

flask_thread = threading.Thread(target=run_flask_app)
flask_thread.start()

# Continuously listen for messages and process them
for message in consumer:
    process_and_save_data(message)