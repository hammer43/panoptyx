# services/shipping_predictor/main.py
# Clean, debug-friendly predictor: reads Avro-registry features, writes JSON predictions + actions.

import json
import os
import time
import hashlib
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

TOPIC_FEATURES = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m_upsert.v1")
TOPIC_PREDICTIONS = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
TOPIC_ACTIONS = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")

GROUP_ID = os.getenv("PREDICTOR_GROUP_ID", "panoptyx.shipping.predictor.v1")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")  # IMPORTANT: don't miss earlier features

# Action gating (defaults chosen to ensure actions actually publish)
ACTION_RATE_LIMIT_SEC = int(os.getenv("ACTION_RATE_LIMIT_SEC", "0"))  # 0 = disable
SLA_ACTION_THRESHOLD = float(os.getenv("SLA_ACTION_THRESHOLD", "0.25"))
PRESSURE_ACTION_THRESHOLD = float(os.getenv("PRESSURE_ACTION_THRESHOLD", "1.0"))


def _kafka_common_conf() -> Dict[str, Any]:
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
    }


def _sr_client() -> SchemaRegistryClient:
    # NOTE: Do NOT pass basic.auth.credentials.source; many python clients reject it.
    return SchemaRegistryClient(
        {
            "url": os.environ["SCHEMA_REGISTRY_URL"],
            "basic.auth.user.info": f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}",
        }
    )


def _now_ms() -> int:
    return int(time.time() * 1000)


def _safe_float(x: Any, default: float = 0.0) -> float:
    try:
        if x is None:
            return default
        return float(x)
    except Exception:
        return default


def _safe_int(x: Any, default: int = 0) -> int:
    try:
        if x is None:
            return default
        return int(x)
    except Exception:
        return default


def _sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


_last_action_ms: Dict[str, int] = {}


def _allow_action(key: str, now_ms: int) -> bool:
    if ACTION_RATE_LIMIT_SEC <= 0:
        return True
    last = _last_action_ms.get(key, 0)
    if now_ms - last >= ACTION_RATE_LIMIT_SEC * 1000:
        _last_action_ms[key] = now_ms
        return True
    return False


def _predict(feat: Dict[str, Any]) -> Dict[str, Any]:
    """
    Convert features -> calibrated-ish probabilities.
    Your features table includes:
      - eta_late_rate_1m
      - pressure_proxy
      - units_1m / orders_1m etc.
    """
    eta_late_rate = _safe_float(feat.get("eta_late_rate_1m"), 0.0)
    pressure = _safe_float(feat.get("pressure_proxy"), 0.0)
    units_1m = _safe_int(feat.get("units_1m"), 0)
    orders_1m = _safe_int(feat.get("orders_1m"), 0)

    # Simple monotone mapping (demo-safe). Keep in [0,1].
    # SLA breach probability increases with eta_late_rate + pressure.
    p_sla = max(0.0, min(1.0, 0.15 + 0.85 * eta_late_rate + 0.10 * max(0.0, pressure - 1.0)))

    # Capacity full probability increases with utilization proxy (units, pressure)
    # (You can replace with a learned model later.)
    util_proxy = 0.0
    try:
        cap = _safe_float(feat.get("carrier_capacity_1h"), 1500.0)
        util_proxy = min(2.0, (float(units_1m) / max(1.0, cap)) * (1.0 + 0.5 * max(0.0, pressure - 1.0)))
    except Exception:
        util_proxy = 0.0
    p_full = max(0.0, min(1.0, 0.05 + 0.60 * util_proxy))

    return {
        "p_sla_breach": p_sla,
        "p_capacity_full": p_full,
        "pressure_proxy": pressure,
        "eta_late_rate_1m": eta_late_rate,
        "units_1m": units_1m,
        "orders_1m": orders_1m,
    }


def _decide_action(feat: Dict[str, Any], pred: Dict[str, Any], now_ms: int) -> Dict[str, Any]:
    """
    Always returns an action dict (never None).
    This ensures actions.v1 actually gets messages.
    """
    lane_id = feat.get("lane_id")
    region = feat.get("region")
    window_end = feat.get("window_end")

    # Key used for rate limiting + downstream joins
    key = f"{lane_id}|{region}"

    p_sla = _safe_float(pred.get("p_sla_breach"), 0.0)
    pressure = _safe_float(pred.get("pressure_proxy"), 0.0)

    action = "HOLD"
    reason = []

    if p_sla >= SLA_ACTION_THRESHOLD:
        action = "REROUTE_FAST"  # e.g., switch carrier/service
        reason.append(f"p_sla_breach>={SLA_ACTION_THRESHOLD}")
    if pressure >= PRESSURE_ACTION_THRESHOLD:
        # If both trigger, prefer capacity relief action
        action = "CAPACITY_RELIEF"  # e.g., split shipment, alternate FC, etc.
        reason.append(f"pressure>={PRESSURE_ACTION_THRESHOLD}")

    # Optional rate limiting (default disabled)
    if action != "HOLD" and not _allow_action(key, now_ms):
        action = "HOLD"
        reason.append("rate_limited")

    # Deterministic action_id (idempotency)
    action_id = _sha256_hex(
        json.dumps(
            {
                "lane_id": lane_id,
                "region": region,
                "window_end": str(window_end),
                "action": action,
                "p_sla": round(p_sla, 6),
                "pressure": round(pressure, 6),
            },
            sort_keys=True,
        )
    )

    print("ACTION:", action, "reason:", reason)

    return {
        "event_ts_ms": now_ms,
        "action_id": action_id,
        "lane_id": lane_id,
        "region": region,
        "window_end": window_end,
        "action": action,
        "reason": reason,
        "p_sla_breach": p_sla,
        "pressure_proxy": pressure,
        "source": "shipping_predictor",
    }


def main() -> None:
    print("Shipping predictor running. models_loaded=False.")
    print(f"Reading {TOPIC_FEATURES} → writing {TOPIC_PREDICTIONS} and {TOPIC_ACTIONS}")

    sr = _sr_client()
    avro_deserializer = AvroDeserializer(sr)

    cconf = _kafka_common_conf()
    cconf.update(
        {
            "group.id": GROUP_ID,
            "auto.offset.reset": earliest,
            "enable.auto.commit": True,
        }
    )
    consumer = Consumer(cconf)
    consumer.subscribe([TOPIC_FEATURES])

    pconf = _kafka_common_conf()
    producer = Producer(pconf)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("CONSUMER ERROR:", msg.error())
                continue

            try:
                feat = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC_FEATURES, MessageField.VALUE),
                )
                if not isinstance(feat, dict):
                    continue

                now_ms = _now_ms()

                pred = _predict(feat)
                out_pred = {
                    "event_ts_ms": now_ms,
                    "lane_id": feat.get("lane_id"),
                    "region": feat.get("region"),
                    "window_end": feat.get("window_end"),
                    **pred,
                    "source": "shipping_predictor",
                }

                # Key for downstream partitioning / joins
                key = f"{out_pred['lane_id']}|{out_pred['region']}"

                producer.produce(
                    TOPIC_PREDICTIONS,
                    key=key.encode("utf-8"),
                    value=json.dumps(out_pred).encode("utf-8"),
                )

                action_obj = _decide_action(feat, pred, now_ms)
                producer.produce(
                    TOPIC_ACTIONS,
                    key=key.encode("utf-8"),
                    value=json.dumps(action_obj).encode("utf-8"),
                )

                # Drive delivery callbacks + ensure actions actually land quickly
                producer.poll(0)
                producer.flush(1)

            except Exception as e:
                print("PREDICTOR ERROR:", repr(e))
                continue

    except KeyboardInterrupt:
        print("Stopping predictor...")
    finally:
        try:
            consumer.close()
        except Exception:
            pass
        try:
            producer.flush(5)
        except Exception:
            pass


if __name__ == "__main__":
    main()

