from __future__ import annotations
import argparse, os, json, time, uuid, random
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Producer

from .protocol import ClickEvent, OrderEvent, InventoryEvent, CompetitorPriceEvent

def iso_now_ms() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

def now_ms() -> int:
    return int(time.time() * 1000)

def kafka_producer_from_env() -> Producer:
    conf = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISMS", "PLAIN"),
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
    }
    return Producer(conf)

def produce_json(p: Producer, topic: str, key: str, payload: dict) -> None:
    p.produce(topic=topic, key=key.encode("utf-8"), value=json.dumps(payload).encode("utf-8"))
    p.poll(0)

def scenario_params(scenario: str, t: int) -> dict:
    if scenario == "normal":
        return {"click_rate": 10, "order_rate": 1, "comp_price": 37.99, "inventory": 60}
    if scenario == "spike":
        if t < 30:
            return {"click_rate": 10, "order_rate": 1, "comp_price": 37.99, "inventory": 60}
        elif t < 60:
            return {"click_rate": 35, "order_rate": 5, "comp_price": 37.99, "inventory": 60}
        else:
            return {"click_rate": 35, "order_rate": 5, "comp_price": 36.49, "inventory": 18}
    if scenario == "undercut":
        if t < 30:
            return {"click_rate": 12, "order_rate": 1, "comp_price": 37.99, "inventory": 60}
        else:
            return {"click_rate": 18, "order_rate": 2, "comp_price": 34.99, "inventory": 55}
    raise ValueError(f"Unknown scenario: {scenario}")

def main():
    load_dotenv()
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="spike", choices=["normal","spike","undercut"])
    ap.add_argument("--duration_s", type=int, default=180)
    ap.add_argument("--products", default="P123,P456,P789")
    ap.add_argument("--region", default="CA-ON")
    ap.add_argument("--price", type=float, default=39.99)
    args = ap.parse_args()

    topic_clicks = os.environ["TOPIC_CLICKS"]
    topic_orders = os.environ["TOPIC_ORDERS"]
    topic_inventory = os.environ["TOPIC_INVENTORY"]
    topic_comp = os.environ["TOPIC_COMPETITOR"]

    products = [p.strip() for p in args.products.split(",") if p.strip()]
    region = args.region

    rnd = random.Random(42)
    producer = kafka_producer_from_env()

    start = time.time()
    last_state_emit = -999

    print(f"Producing scenario={args.scenario} for {args.duration_s}s")
    while True:
        t = int(time.time() - start)
        if t >= args.duration_s:
            break
        knobs = scenario_params(args.scenario, t)

        # Emit inventory + competitor every 5s
        if t - last_state_emit >= 5:
            last_state_emit = t
            for product_id in products:
                key = f"{product_id}|{region}"
                ts = now_ms()
                inv = InventoryEvent(
                    event_id=str(uuid.uuid4()),
                    event_ts_ms=ts,
                    event_time=iso_now_ms(),
                    product_id=product_id,
                    region=region,
                    on_hand=max(0, knobs["inventory"] + rnd.randint(-3,3)),
                    reserved=rnd.randint(0,5),
                    inbound_qty=50,
                    inbound_eta_minutes=180,
                )
                comp = CompetitorPriceEvent(
                    event_id=str(uuid.uuid4()),
                    event_ts_ms=ts,
                    event_time=iso_now_ms(),
                    product_id=product_id,
                    region=region,
                    competitor="CompA",
                    competitor_price=float(knobs["comp_price"]),
                )
                produce_json(producer, topic_inventory, key, inv.model_dump())
                produce_json(producer, topic_comp, key, comp.model_dump())

        # Emit clicks + orders every second
        for product_id in products:
            key = f"{product_id}|{region}"

            for _ in range(knobs["click_rate"]):
                ts = now_ms()
                click = ClickEvent(
                    event_id=str(uuid.uuid4()),
                    event_ts_ms=ts,
                    event_time=iso_now_ms(),
                    product_id=product_id,
                    region=region,
                    session_id=f"S{rnd.randint(1000,9999)}",
                    user_id_hash=f"U{rnd.randint(10000,99999)}",
                    price_seen=args.price,
                    channel="web",
                )
                produce_json(producer, topic_clicks, key, click.model_dump())

            for _ in range(knobs["order_rate"]):
                ts = now_ms()
                order = OrderEvent(
                    event_id=str(uuid.uuid4()),
                    event_ts_ms=ts,
                    event_time=iso_now_ms(),
                    product_id=product_id,
                    region=region,
                    order_id=f"O{rnd.randint(100000,999999)}",
                    qty=1,
                    unit_price=args.price,
                    currency="CAD",
                )
                produce_json(producer, topic_orders, key, order.model_dump())

        producer.flush(0)
        time.sleep(1)

    producer.flush(10)
    print("Done.")

if __name__ == "__main__":
    main()
