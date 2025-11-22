from kafka import KafkaProducer,KafkaConsumer
import os
import json
#Kafka Settings
bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
recv_topic = 'generated_data'
send_topic = 'validated_data'
valid_data_types = {'stock_price', 'order_book', 'news_sentiment', 'market_data', 'economic_indicator'}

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

print(f'Validation MicroService is runnning. waiting for new msgs on Topic = {recv_topic}')
for message in consumer:
    try:
        print("*" * 20)

        # Decode the message and load JSON data
        received_data = json.loads(message.value.decode('utf-8'))
        
        # Check if the "data_type" is valid
        if 'data_type' in received_data and received_data['data_type'] in valid_data_types:
            
            # Check fields based on the data_type
            data_type = received_data['data_type']
            
            if data_type == 'stock_price':
                required_fields = {'stock_symbol', 'opening_price', 'closing_price', 'high', 'low', 'volume', 'timestamp'}
            elif data_type == 'order_book':
                required_fields = {'stock_symbol', 'order_type', 'price', 'quantity', 'timestamp'}
            elif data_type == 'news_sentiment':
                required_fields = {'stock_symbol', 'sentiment_score', 'sentiment_magnitude', 'timestamp'}
            elif data_type == 'market_data':
                required_fields = {'stock_symbol', 'market_cap', 'pe_ratio', 'timestamp'}
            elif data_type == 'economic_indicator':
                required_fields = {'indicator_name', 'value', 'timestamp'}
            else:
                # Unknown data type, skip processing
                print(f"Unknown data type: {data_type}")
                continue
            # Check if all required fields are present
            if required_fields.issubset(received_data.keys()):
                print(f"Received valid {data_type} data: {received_data}")
                json_data = json.dumps(received_data).encode('utf-8')
                producer.send(send_topic, value=json_data)
                print(f"Data sent to {send_topic}.")
            else:
                print(f"Missing fields in {data_type} data: {received_data}")

        else:
            print(f"Ignoring invalid data: {received_data}")

    except Exception as e:
        print(f"Error processing message: {e}")