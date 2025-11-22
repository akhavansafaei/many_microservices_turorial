from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import os
import time
import socket

bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', 'kafka')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')

def is_kafka_running(hostname):
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=f'{hostname}:{bootstrap_port}')
        admin_client.list_topics()
        return True
    except KafkaError as e:
        print(f'{hostname}:{bootstrap_port} : {e}')
        return False
    return False


if is_kafka_running(bootstrap_hostname):
    print(f"Kafka is running on {bootstrap_hostname}:{bootstrap_port}.")



