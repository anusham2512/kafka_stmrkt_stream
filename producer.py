import time
import json
import requests
from kafka import KafkaProducer

# Kafka configuration
KAFKA_BROKER = 'localhost:9094'
TOPIC = 'api-stock'

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# API URL (CoinGecko)
API_URL = 'https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd'

try:
    while True:
        response = requests.get(API_URL)
        data = response.json()

        # Add timestamp
        message = {
            'timestamp': int(time.time()),
            'prices': data
        }

        # Send to Kafka
        producer.send(TOPIC, value=message)
        print(f"Sent: {message}")

        # Wait 5 seconds
        time.sleep(30)

except KeyboardInterrupt:
    print("Stopping producer...")
finally:
    producer.close()
