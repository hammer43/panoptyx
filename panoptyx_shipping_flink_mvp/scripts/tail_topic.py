import argparse
import os
from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

def conf(group_id: str):
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing KAFKA_* env vars")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "group.id": group_id,
        "auto.offset.reset": "latest",
    }

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    args = ap.parse_args()
    c = Consumer(conf("tail-topic"))
    c.subscribe([args.topic])
    print("Tailing", args.topic)
    while True:
        msg = c.poll(1.0)
        if not msg:
            continue
        if msg.error():
            continue
        try:
            k = msg.key().decode("utf-8") if msg.key() else ""
            v = msg.value().decode("utf-8")
            print(k, v)
        except Exception:
            pass

if __name__ == "__main__":
    main()
