import json
from confluent_kafka import Producer
from dotenv import load_dotenv
import requests
import os

# Load environment variables
load_dotenv()

# Kafka producer configuration
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_config)

def delivery_callback(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered to {msg.topic()} [partition {msg.partition()}] at offset {msg.offset()}")
        print(f"Message: {msg.value().decode('utf-8')}")

def get_stock_price(market="stocks", active=True, order="asc", limit=100, sort="ticker"):
    api_key = os.getenv("POLYGON_API_KEY")
    if api_key is None:
        raise Exception("API key not found in .env file.")

    url = "https://api.polygon.io/v3/reference/tickers"
    params = {
        "market": market,
        "active": str(active).lower(),
        "order": order,
        "limit": limit,
        "sort": sort,
        "apiKey": api_key
    }

    data = None
    try:
        response = requests.get(url, params=params)
        response.raise_for_status()
        data = response.json()
        return data
    except Exception as e:
        print("Error fetching data:", e)
        return None

# --- MAIN EXECUTION ---
if __name__ == "__main__":
    data = get_stock_price()

    if data and "results" in data:
        for stock in data["results"]:
            value = json.dumps(stock).encode('utf-8')
            producer.produce(
                topic="stocks",
                value=value,
                callback=delivery_callback
            )
            producer.poll(0)  # allows callbacks to run

        producer.flush()
        print("✅ All messages sent to Kafka.")
    else:
        print("No data to send.")
