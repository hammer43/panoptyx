"""Shipping baselines for Panoptyx Shipping.

Consumes: panoptyx.shipping.features_1m.v1
Produces: panoptyx.shipping.baseline_actions.v1

Baselines (baseline_id):
  - always_hold: always HOLD (cheapest proxy)
  - threshold_expedite: EXPEDITE when SLA/pressure is high
  - threshold_reroute: REROUTE when capacity pressure is high

This is intentionally simple: it gives you a concrete baseline to beat in a demo.
"""

import json
import os
import time
from typing import Dict

from services.common.serde import make_feature_deserializer
from confluent_kafka import Consumer, Producer


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("KAFKA_API_KEY", "")
API_SECRET = os.getenv("KAFKA_API_SECRET", "")

feature_deser = make_feature_deserializer()

TOPIC_FEATURES = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m.v1")
TOPIC_BASELINES = os.getenv("TOPIC_BASELINES", "panoptyx.shipping.baseline_actions.v1")

# Policy knobs
SLA_EXPD_THRESH = float(os.getenv("BASELINE_SLA_EXPD_THRESH", "0.60"))
PRESSURE_EXPD_THRESH = float(os.getenv("BASELINE_PRESSURE_EXPD_THRESH", "0.85"))
PRESSURE_REROUTE_THRESH = float(os.getenv("BASELINE_PRESSURE_REROUTE_THRESH", "0.90"))
CAPACITY_LOW_THRESH = float(os.getenv("BASELINE_CAPACITY_LOW_THRESH", "10"))


def _kafka_common_conf() -> Dict[str, str]:
    if not BOOTSTRAP or not API_KEY or not API_SECRET:
        raise RuntimeError("Missing Confluent Cloud config. Set KAFKA_BOOTSTRAP_SERVERS, KAFKA_API_KEY, KAFKA_API_SECRET.")
    return {
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "broker.address.family": "v4",
        "client.dns.lookup": "use_all_dns_ips",

    }


def _consumer(group_id: str) -> Consumer:
    conf = _kafka_common_conf()
    conf.update({
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    return Consumer(conf)


def _producer() -> Producer:
    return Producer(_kafka_common_conf())


def _emit(prod: Producer, key: str, payload: dict):
    prod.produce(TOPIC_BASELINES, key=key.encode("utf-8"), value=json.dumps(payload).encode("utf-8"))
    prod.poll(0)


def main() -> None:
    cons = _consumer("panoptyx-shipping-baselines")
    prod = _producer()
    cons.subscribe([TOPIC_FEATURES])

    print(f"Shipping baselines running. Reading {TOPIC_FEATURES} → writing {TOPIC_BASELINES}")

    while True:
        msg = cons.poll(1.0)
        if not msg:
            continue
        if msg.error():
            # transient errors are common in demo environments
            continue

        try:
            feat = feature_deser(msg.value(), TOPIC_FEATURES)
            lane = feat.get("lane_id")
            region = feat.get("region")
            window_end = feat.get("window_end")

            pressure = float(feat.get("pressure_proxy", 0.0))
            cap = float(feat.get("carrier_capacity_1h", 0.0))
            eta_late_rate = float(feat.get("eta_late_rate_1m", 0.0))

            key = f"{lane}|{region}"
            now_ms = int(time.time() * 1000)

            # Baseline 1: cheapest proxy
            _emit(prod, key, {
                "event_ts_ms": now_ms,
                "lane_id": lane,
                "region": region,
                "window_end": window_end,
                "baseline_id": "always_hold",
                "action": "HOLD",
                "policy_version": "shipping-baseline-v1",
            })

            # Baseline 2: expedite on high risk proxies
            action2 = "EXPEDITE" if (eta_late_rate >= SLA_EXPD_THRESH or pressure >= PRESSURE_EXPD_THRESH) else "HOLD"
            _emit(prod, key, {
                "event_ts_ms": now_ms,
                "lane_id": lane,
                "region": region,
                "window_end": window_end,
                "baseline_id": "threshold_expedite",
                "action": action2,
                "policy_version": "shipping-baseline-v1",
            })

            # Baseline 3: reroute when capacity is tight
            action3 = "REROUTE" if (pressure >= PRESSURE_REROUTE_THRESH or cap <= CAPACITY_LOW_THRESH) else "HOLD"
            _emit(prod, key, {
                "event_ts_ms": now_ms,
                "lane_id": lane,
                "region": region,
                "window_end": window_end,
                "baseline_id": "threshold_reroute",
                "action": action3,
                "policy_version": "shipping-baseline-v1",
            })

            prod.poll(0)
        except Exception:
            continue


if __name__ == "__main__":
    main()