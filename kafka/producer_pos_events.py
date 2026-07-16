"""
STEP 10a: Kafka PRODUCER - simulates a POS terminal publishing a sale event
the instant a customer checks out. This runs continuously, completely
separate from the nightly batch ETL above.
"""
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

TOPIC = "pos-sales-events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

PRODUCT_IDS = list(range(101, 126))  # matches dim_product ids generated earlier
STORE_IDS = list(range(1, 51))

def make_sale_event():
    return {
        "event_id": random.randint(1, 10_000_000),
        "product_id": random.choice(PRODUCT_IDS),
        "store_id": random.choice(STORE_IDS),
        "quantity": random.randint(1, 3),
        "timestamp": datetime.utcnow().isoformat(),
    }

if __name__ == "__main__":
    print(f"Producing sale events to topic '{TOPIC}'... Ctrl+C to stop")
    while True:
        event = make_sale_event()
        producer.send(TOPIC, value=event)
        print(f"[PRODUCED] {event}")
        time.sleep(1)  # one sale per second, simulating live store traffic
