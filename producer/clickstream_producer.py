import json
import logging
import os
import random
import time
import uuid
from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clickstream_events")
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")

PRODUCTS = ["prod_101", "prod_202", "prod_303", "prod_404", "prod_505"]
EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "remove_from_cart", "wishlist"]
PAGES = ["/home", "/product", "/cart", "/checkout", "/wishlist"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def generate_event():
    return {
        "user_id": f"user_{random.randint(1, 100)}",
        "session_id": str(uuid.uuid4()),
        "product_id": random.choice(PRODUCTS),
        "event_type": random.choice(EVENT_TYPES),
        "page_url": random.choice(PAGES),
        "event_timestamp": int(time.time() * 1000)
    }

if __name__ == "__main__":
    logger.info(f"Starting producer, publishing to topic: {KAFKA_TOPIC}")
    while True:
        try:
            event = generate_event()
            producer.send(KAFKA_TOPIC, value=event)
            logger.info(f"Sent event: {event}")
        except Exception as e:
            logger.error(f"Failed to send event: {e}")
        time.sleep(1)
