"""Synthetic shipping stream generator for Panoptyx Shipping.

Emits:
  - orders (SLA)
  - shipment updates (ETA)
  - carrier capacity
  - FC capacity

Keyed by lane_id|region to keep streaming joins partition-local.

Scenarios:
  - baseline
  - surge
  - capacity_drop
  - fc_bottleneck
"""

import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", "panoptyx.shipping.orders.v1")
TOPIC_SHIP = os.getenv("TOPIC_SHIPMENT_UPDATES", "panoptyx.shipping.shipment_updates.v1")
TOPIC_CCAP = os.getenv("TOPIC_CARRIER_CAPACITY", "panoptyx.shipping.carrier_capacity.v1")
TOPIC_FCAP = os.getenv("TOPIC_FC_CAPACITY", "panoptyx.shipping.fc_capacity.v1")

LANES = ["L1", "L2", "L3", "L4"]
REGIONS = ["US-NY", "US-CA", "CA-ON", "TX"]
FCS = ["FC1", "FC2"]
CARRIERS = ["CARR_A", "CARR_B", "CARR_C"]


def _conf():
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET.")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
    }


def pk(lane_id: str, region: str) -> str:
    return f"{lane_id}|{region}"


def now_ms() -> int:
    return int(time.time() * 1000)


def iso_ms(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def emit(prod: Producer, topic: str, key: str, payload: dict):
    prod.produce(topic, key=key.encode("utf-8"), value=json.dumps(payload).encode("utf-8"))
    prod.poll(0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="baseline", choices=["baseline", "surge", "capacity_drop", "fc_bottleneck"])
    ap.add_argument("--rate", type=float, default=8.0, help="loop rate (Hz); influences emission frequency")
    args = ap.parse_args()

    prod = Producer(_conf())

    # Base levels (rough)
    base_orders_per_sec = 1.5
    base_carrier_cap = 120  # units per hour per lane
    base_fc_cap = 400       # units per hour per FC

    t0 = time.time()
    order_id = 0

    print(f"Shipping generator running. scenario={args.scenario}")
    print(f"Topics: {TOPIC_ORDERS}, {TOPIC_SHIP}, {TOPIC_CCAP}, {TOPIC_FCAP}")

    while True:
        ts = now_ms()

        # scenario multipliers after 15 seconds
        vol_mult = 1.0
        cap_mult = 1.0
        fc_mult = 1.0
        after = (time.time() - t0) > 15

        if args.scenario == "surge" and after:
            vol_mult = 2.5
        elif args.scenario == "capacity_drop" and after:
            cap_mult = 0.5
        elif args.scenario == "fc_bottleneck" and after:
            fc_mult = 0.5

        # Emit capacity snapshots every ~5s
        if int(time.time() * 10) % 50 == 0:
            for lane in LANES:
                for region in REGIONS:
                    cap = int(base_carrier_cap * cap_mult + random.randint(-10, 10))
                    payload = {
                        "event_ts_ms": ts,
                        "event_time": iso_ms(ts),
                        "lane_id": lane,
                        "region": region,
                        "available_capacity_1h": max(0, cap),
                    }
                    emit(prod, TOPIC_CCAP, pk(lane, region), payload)

            for fc in FCS:
                payload = {
                    "event_ts_ms": ts,
                    "event_time": iso_ms(ts),
                    "fc_id": fc,
                    "available_capacity_1h": max(0, int(base_fc_cap * fc_mult + random.randint(-25, 25))),
                }
                emit(prod, TOPIC_FCAP, fc, payload)

        # Emit orders (probabilistic)
        if random.random() < (base_orders_per_sec * vol_mult) / max(1.0, args.rate):
            order_id += 1
            lane = random.choice(LANES)
            region = random.choice(REGIONS)
            fc = random.choice(FCS)
            carrier = random.choice(CARRIERS)
            units = max(1, int(random.gauss(3, 1)))

            sla_hours = random.choice([24, 36, 48, 72])
            sla_deadline = ts + sla_hours * 3600 * 1000

            order = {
                "event_ts_ms": ts,
                "event_time": iso_ms(ts),
                "order_id": f"O{order_id:07d}",
                "lane_id": lane,
                "region": region,
                "fc_id": fc,
                "carrier": carrier,
                "units": units,
                "sla_deadline_ts_ms": sla_deadline,
            }
            emit(prod, TOPIC_ORDERS, pk(lane, region), order)

            # Shipment created + ETA
            delay_hours = random.gauss(18, 6)
            if after and args.scenario in ("capacity_drop", "fc_bottleneck"):
                delay_hours *= 1.4
            eta_ts = ts + int(max(2, delay_hours) * 3600 * 1000)

            ship = {
                "event_ts_ms": ts + 500,
                "event_time": iso_ms(ts + 500),
                "shipment_id": f"S{order_id:07d}",
                "order_id": order["order_id"],
                "lane_id": lane,
                "region": region,
                "status": "CREATED",
                "eta_ts_ms": eta_ts,
                "actual_delivery_ts_ms": None,
                "sla_deadline_ts_ms": sla_deadline,
            }
            emit(prod, TOPIC_SHIP, pk(lane, region), ship)

        time.sleep(1.0 / args.rate)


if __name__ == "__main__":
    main()
