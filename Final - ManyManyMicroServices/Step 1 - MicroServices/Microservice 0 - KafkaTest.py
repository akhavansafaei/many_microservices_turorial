from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import os
import time
import socket

bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9093')
Kafka_HostName = None
def get_ip_addresses():
    ip_list = []
    try:
        host_name = socket.gethostname()
        ip_addresses = socket.gethostbyname_ex(host_name)
        print(f"IP addresses for {host_name}:")
        for ip_address in ip_addresses[2]:
            print(ip_address)
            ip_list.append(ip_address)

    except socket.error as e:
        print(f"Error: {e}")
    return ip_list

ip_list = get_ip_addresses()

def is_kafka_running(hostname):
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=f'{hostname}:{bootstrap_port}')
        admin_client.list_topics()
        return True
    except KafkaError as e:
        print(f'{hostname} : {e}')
        return False
    return False


if is_kafka_running(bootstrap_hostname):
    print(f"Kafka is running on {bootstrap_hostname}:{bootstrap_port}.    ")
    Kafka_HostName = bootstrap_hostname



