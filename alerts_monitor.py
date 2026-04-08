from kafka import KafkaConsumer
import json
from configs import kafka_config

# Створення Kafka Consumer для одного вихідного топіка Spark
consumer = KafkaConsumer(
    "mandanchenko_hw6_alerts_output", 
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN',
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='mandanchenko_hw6_monitor_group' # Нова група для нового ДЗ
)

print("Monitoring Spark Streaming alerts in real-time...")

# Обробка повідомлень
for message in consumer:
    print(f"ALERT RECEIVED: {message.value}")