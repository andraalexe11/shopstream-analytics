import csv
import json
import random
import time
import uuid
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NAME = "clickstream-events"
CATALOG_PATH = "data/reference/product_catalog.csv"


def load_catalog(path: str) -> list[dict]:
    with open(path, mode="r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def build_event(session_id: str, user_id: str, product: dict, event_type: str, ip: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "session_id": session_id,
        "user_id": user_id,
        "product_id": product["product_id"],
        "event_type": event_type,
        "price": float(product["retail_price"]),
        "ip_address": ip,
    }


def main():
    catalog = load_catalog(CATALOG_PATH)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producer connected to {KAFKA_BOOTSTRAP} -> topic '{TOPIC_NAME}'")

    tick = 0
    bot_ip = "185.220.101.42"

    try:
        while True:
            tick += 1
            session_id = f"sess_{random.randint(1000, 9999)}"
            user_id = f"usr_{random.randint(100, 999)}"
            ip = fake.ipv4_public()
            product = random.choice(catalog)

            events = [build_event(session_id, user_id, product, "view", ip)]

            if random.random() < 0.45:
                events.append(build_event(session_id, user_id, product, "add_to_cart", ip))
                outcome = random.random()
                if outcome < 0.55:
                    events.append(build_event(session_id, user_id, product, "checkout_success", ip))
                elif outcome < 0.75:
                    events.append(build_event(session_id, user_id, product, "remove_from_cart", ip))

            for ev in events:
                producer.send(TOPIC_NAME, key=session_id, value=ev)

            if tick % 25 == 0:
                print(f"[SIMULATION] Injecting bot scraping spike from IP {bot_ip}...")
                for _ in range(120):
                    target = random.choice(catalog)
                    bot_ev = build_event(f"sess_{random.randint(9000, 9999)}", "usr_000", target, "view", bot_ip)
                    producer.send(TOPIC_NAME, key=bot_ev["session_id"], value=bot_ev)

            producer.flush()
            print(f"Sent {len(events)} session events (session={session_id})")
            time.sleep(0.8)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.close()


if __name__ == "__main__":
    main()