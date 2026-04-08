import uuid, time, random, json
from kafka import KafkaProducer
from configs import kafka_config

producer = KafkaProducer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol='SASL_PLAINTEXT', sasl_mechanism='PLAIN',
    sasl_plain_username=kafka_config['username'], sasl_plain_password=kafka_config['password'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensor_id = str(random.randint(100, 999)) # Фіксований ID для одного запуску
topic = "mandanchenko_hw6_building_sensors"

print(f"Sensor {sensor_id} started sending data...")

try:
    while True:
        data = {
            "sensor_id": sensor_id,
            "timestamp": time.time(),
            "temperature": random.randint(25, 45),
            "humidity": random.randint(15, 85)
        }
        producer.send(topic, value=data)
        producer.flush()
        print(f"Sent: {data}")
        time.sleep(2)
except KeyboardInterrupt:
    producer.close()