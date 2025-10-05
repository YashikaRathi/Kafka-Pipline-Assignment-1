import requests
import time
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

URL = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd"

def stream_crypto_prices():
    while True:
        try:
            response = requests.get(URL)
            data = response.json()

            for coin, info in data.items():
                record = {
                    "coin": coin,
                    "price_usd": info["usd"]
                }
                producer.send("crypto-raw-data", value=record)
                print(f"Sent to Kafka: {record}")
            time.sleep(10)
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(15)

if __name__ == "__main__":
    stream_crypto_prices()