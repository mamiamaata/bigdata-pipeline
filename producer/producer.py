"""
Fake e-commerce order producer.
Generates random order events and publishes them to a Kafka topic.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
EVENTS_PER_SECOND = float(os.environ.get("EVENTS_PER_SECOND", "2"))

CATEGORIES = ["electronics", "books", "clothing", "home", "sports", "toys", "beauty"]
PRODUCTS = {
    "electronics": ["Headphones", "Smartphone", "Laptop", "Smartwatch", "Tablet"],
    "books": ["Novel", "Cookbook", "Biography", "Comic", "Textbook"],
    "clothing": ["T-Shirt", "Jeans", "Jacket", "Sneakers", "Hat"],
    "home": ["Lamp", "Pillow", "Blender", "Rug", "Mug"],
    "sports": ["Yoga Mat", "Dumbbell", "Soccer Ball", "Bicycle", "Tent"],
    "toys": ["Puzzle", "Action Figure", "Board Game", "Lego Set", "Drone"],
    "beauty": ["Shampoo", "Perfume", "Lipstick", "Face Cream", "Sunscreen"],
}
COUNTRIES = ["US", "MA", "FR", "DE", "ES", "UK", "CA"]


def make_order():
    category = random.choice(CATEGORIES)
    product = random.choice(PRODUCTS[category])
    quantity = random.randint(1, 5)
    unit_price = round(random.uniform(5, 500), 2)

    return {
        "order_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "category": category,
        "product": product,
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(quantity * unit_price, 2),
        "country": random.choice(COUNTRIES),
    }


def connect_with_retry(max_retries=20, delay=5):
    for attempt in range(1, max_retries + 1):
        try:
            print(f"[producer] Connecting to Kafka at {BOOTSTRAP_SERVERS} (attempt {attempt})...")
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
        except NoBrokersAvailable:
            print("[producer] Kafka not ready yet, retrying...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after multiple retries")


def main():
    producer = connect_with_retry()
    print(f"[producer] Connected. Publishing to topic '{TOPIC}' at ~{EVENTS_PER_SECOND} events/sec.")

    sleep_time = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 1.0

    count = 0
    try:
        while True:
            order = make_order()
            producer.send(TOPIC, key=order["category"], value=order)
            count += 1
            if count % 10 == 0:
                print(f"[producer] Sent {count} orders so far... last={order}")
            time.sleep(sleep_time)
    except KeyboardInterrupt:
        print("[producer] Stopping.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
