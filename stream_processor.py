from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    'crypto-raw-data',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def tag_price_level(price):
    if price > 1000:
        return "high"
    elif price > 100:
        return "medium"
    else:
        return "low"

for message in consumer:
    record = message.value
    record["tag"] = tag_price_level(record["price_usd"])
    producer.send("crypto-processed-data", value=record)
    print(f"Tagged and forwarded: {record}")