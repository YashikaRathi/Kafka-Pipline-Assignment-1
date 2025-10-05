from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    'crypto-processed-data',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

client = MongoClient("localhost", 27017)
db = client.crypto_db
collection = db.crypto_prices

for message in consumer:
    record = message.value
    collection.insert_one(record)
    print(f"Inserted into MongoDB: {record}")