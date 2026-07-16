"""
STEP 10b: Kafka CONSUMER - reacts to every sale event the instant it's
published and decrements stock in PostgreSQL. This is what gives "near
real-time inventory visibility" - the batch ETL above only refreshes once
a night, but this loop reacts within milliseconds of a sale.
"""
import json
import psycopg2
from kafka import KafkaConsumer

TOPIC = "pos-sales-events"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="inventory-updater",
)

conn = psycopg2.connect(dbname="retail_dw", user="postgres", password="postgres", host="localhost")
conn.autocommit = True
cur = conn.cursor()

# inventory table is separate from the analytics fact table on purpose -
# it's an OPERATIONAL table that gets hit thousands of times a day, the
# analytics warehouse is not built for that access pattern
cur.execute("""
    CREATE TABLE IF NOT EXISTS inventory (
        product_id INT PRIMARY KEY,
        store_id INT,
        stock_on_hand INT DEFAULT 200
    );
""")

if __name__ == "__main__":
    print(f"Listening on '{TOPIC}' for sale events...")
    for msg in consumer:
        event = msg.value
        cur.execute("""
            INSERT INTO inventory (product_id, store_id, stock_on_hand)
            VALUES (%s, %s, 200 - %s)
            ON CONFLICT (product_id) DO UPDATE
            SET stock_on_hand = inventory.stock_on_hand - %s
        """, (event["product_id"], event["store_id"], event["quantity"], event["quantity"]))
        print(f"[INVENTORY UPDATED] product_id={event['product_id']} -qty={event['quantity']}")
