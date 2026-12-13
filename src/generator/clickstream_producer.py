import csv
import json
import os
import random
import time
import uuid
from datetime import UTC, datetime

from faker import Faker
from kafka import KafkaProducer

fake = Faker()

# Defaults are for running on the host; docker-compose overrides them with service names.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_NAME = "clickstream-events"
CATALOG_PATH = "data/reference/product_catalog.csv"

BOT_IP = "185.220.101.42"
BOT_BURST_SIZE = 120
BOT_EVERY_N_TICKS = 25


def load_catalog(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def build_event(session_id: str, user_id: str, product: dict, event_type: str, ip: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "session_id": session_id,
        "user_id": user_id,
        "product_id": product["product_id"],
        "event_type": event_type,
        "price": float(product["retail_price"]),
        "ip_address": ip,
    }


def new_session_id() -> str:
    # Random numbers from a small range collide quickly and merge different shoppers into one
    # "session", which skews the batch layer's per-session funnel metrics. UUIDs don't collide.
    return f"sess_{uuid.uuid4().hex}"


def build_session_events(catalog: list[dict]) -> list[dict]:
    """One shopper session: always a view, then maybe add_to_cart, then checkout or removal."""
    session_id = new_session_id()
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

    return events


def build_bot_burst(catalog: list[dict], bot_ip: str = BOT_IP, size: int = BOT_BURST_SIZE) -> list[dict]:
    """A scraping spike: many product views from a single IP in a very short time."""
    return [
        build_event(new_session_id(), "usr_000", random.choice(catalog), "view", bot_ip)
        for _ in range(size)
    ]


def main():
    catalog = load_catalog(CATALOG_PATH)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producer connected to {KAFKA_BOOTSTRAP} -> topic '{TOPIC_NAME}'")

    tick = 0

    try:
        while True:
            tick += 1
            events = build_session_events(catalog)
            for ev in events:
                producer.send(TOPIC_NAME, key=ev["session_id"], value=ev)

            if tick % BOT_EVERY_N_TICKS == 0:
                print(f"[SIMULATION] Injecting bot scraping spike from IP {BOT_IP}...")
                for bot_ev in build_bot_burst(catalog):
                    producer.send(TOPIC_NAME, key=bot_ev["session_id"], value=bot_ev)

            producer.flush()
            print(f"Sent {len(events)} session events (session={events[0]['session_id']})")
            time.sleep(0.8)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
