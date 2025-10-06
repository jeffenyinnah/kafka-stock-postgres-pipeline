import json
import os
from datetime import datetime

import psycopg2
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv()

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'first-kafka-test',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe(["stocks"])

print("🟢 Consumer is running and subscribed to topic = stocks")

print("Connecting to Postgres DB...")
conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    database=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
    port=5433
)
cursor = conn.cursor()
print("✅ Connected to Postgres DB")

print("Creating tables...")
cursor.execute("""
               CREATE TABLE IF NOT EXISTS stocks
               (
                   ticker
                   TEXT
                   PRIMARY
                   KEY,
                   name
                   TEXT,
                   market
                   TEXT,
                   locale
                   TEXT,
                   primary_exchange
                   TEXT,
                   type
                   TEXT,
                   active
                   BOOLEAN,
                   currency_name
                   TEXT,
                   cik
                   TEXT,
                   composite_figi
                   TEXT,
                   share_class_figi
                   TEXT,
                   last_updated_utc
                   TIMESTAMP
               )
               """)
conn.commit()
print("✅ Table created/verified\n")


def insert_stock(record):
    try:
        # Parse the last_updated_utc if it exists
        last_updated = record.get("last_updated_utc")
        if last_updated:
            # Convert from ISO format to timestamp
            last_updated = datetime.fromisoformat(last_updated.replace('Z', '+00:00'))

        # Convert active to boolean
        active = record.get("active")
        if isinstance(active, str):
            active = active.lower() == 'true'

        cursor.execute("""
                       INSERT INTO stocks (ticker, name, market, locale, primary_exchange, type, active,
                                           currency_name, cik, composite_figi, share_class_figi, last_updated_utc)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (ticker) DO
                       UPDATE SET
                           name = EXCLUDED.name,
                           market = EXCLUDED.market,
                           locale = EXCLUDED.locale,
                           primary_exchange = EXCLUDED.primary_exchange,
                           type = EXCLUDED.type,
                           active = EXCLUDED.active,
                           currency_name = EXCLUDED.currency_name,
                           cik = EXCLUDED.cik,
                           composite_figi = EXCLUDED.composite_figi,
                           share_class_figi = EXCLUDED.share_class_figi,
                           last_updated_utc = EXCLUDED.last_updated_utc
                       """, (
                           record.get("ticker"),
                           record.get("name"),
                           record.get("market"),
                           record.get("locale"),
                           record.get("primary_exchange"),
                           record.get("type"),
                           active,
                           record.get("currency_name"),
                           record.get("cik"),
                           record.get("composite_figi"),
                           record.get("share_class_figi"),
                           last_updated
                       ))
        conn.commit()
        print(f"✅ Inserted/Updated: {record.get('ticker')} - {record.get('name')}")
        return True
    except Exception as e:
        print(f"❌ DB insert error for {record.get('ticker')}: {e}")
        conn.rollback()
        return False


print("⏳ Waiting for messages...\n")
message_count = 0
success_count = 0
no_message_count = 0

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            no_message_count += 1
            if no_message_count % 10 == 0:
                print(f"⏱️  Still waiting... (checked {no_message_count} times, processed {success_count} messages)")
            continue
        no_message_count = 0  # Reset counter when we get a message
        if msg.error():
            print(f"❌ Consumer error: {msg.error()}")
            continue

        value = msg.value()
        message_count += 1

        try:
            stock = json.loads(value)
            print(f"\n📩 Message #{message_count} from topic '{msg.topic()}'")
            print(f"   Ticker: {stock.get('ticker')}")

            if insert_stock(stock):
                success_count += 1

        except json.JSONDecodeError as e:
            print(f"❌ JSON decode error: {e}")
        except Exception as e:
            print(f"❌ Unexpected error: {e}")

except KeyboardInterrupt:
    print(f"\n\n🛑 Stopping Consumer")
    print(f"📊 Statistics: {success_count}/{message_count} messages successfully processed")

finally:
    consumer.close()
    cursor.close()
    conn.close()
    print("✅ Cleanup complete")