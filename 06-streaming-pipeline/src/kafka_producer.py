"""
Kafka Producer — Simulates real-time order events
Roles: Streaming Data Engineer, Data Pipeline Engineer

Publishes JSON order events to a Kafka topic at a configurable rate.
Run: python src/kafka_producer.py
"""
import json
import time
import random
import uuid
import logging
from datetime import datetime
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KafkaProducer")

KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPIC             = "order-events"

PRODUCTS = [
    {"id": "PROD-A1", "name": "Laptop Pro", "category": "Electronics", "price": 1299.99},
    {"id": "PROD-B2", "name": "Wireless Mouse", "category": "Peripherals", "price": 29.99},
    {"id": "PROD-C3", "name": "USB-C Hub", "category": "Accessories", "price": 49.99},
    {"id": "PROD-D4", "name": "Mechanical Keyboard", "category": "Peripherals", "price": 149.99},
    {"id": "PROD-E5", "name": "Monitor 27\"", "category": "Electronics", "price": 599.99},
]

REGIONS   = ["US-EAST", "US-WEST", "EU-CENTRAL", "APAC", "LATAM"]
STATUSES  = ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED"]


def generate_order_event() -> dict:
    product  = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    return {
        "event_id":       str(uuid.uuid4()),
        "event_type":     "ORDER_PLACED",
        "order_id":       f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "customer_id":    f"CUST-{random.randint(1000, 9999)}",
        "product_id":     product["id"],
        "product_name":   product["name"],
        "category":       product["category"],
        "region":         random.choice(REGIONS),
        "quantity":       quantity,
        "unit_price":     product["price"],
        "total_revenue":  round(quantity * product["price"], 2),
        "status":         random.choice(STATUSES),
        "event_timestamp": datetime.utcnow().isoformat() + "Z",
    }


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",                          # Wait for all replicas
        retries=3,
        compression_type="gzip",
        batch_size=16384,
        linger_ms=10,
    )


def run(events_per_second: int = 5, total_events: int = 1000):
    producer = create_producer()
    logger.info(f"Publishing to topic '{KAFKA_TOPIC}' at {events_per_second} events/sec")

    for i in range(total_events):
        event = generate_order_event()

        future = producer.send(
            topic=KAFKA_TOPIC,
            key=event["order_id"],
            value=event,
        )
        future.add_errback(lambda e: logger.error(f"Send failed: {e}"))

        if (i + 1) % 100 == 0:
            logger.info(f"Published {i + 1:,} / {total_events:,} events")

        time.sleep(1 / events_per_second)

    producer.flush()
    producer.close()
    logger.info(f"Done. Published {total_events:,} order events to '{KAFKA_TOPIC}'")


if __name__ == "__main__":
    run(events_per_second=10, total_events=500)
