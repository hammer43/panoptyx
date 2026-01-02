# services/shipping_predictor/main.py
# Clean predictor: reads features (SR-framed JSON or Avro/JSON), writes JSON predictions + actions.

from __future__ import annotations

import hashlib
import json
import os
import time
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, Producer
from services.common.serde import make_feature_deserializer

# --- env / topics ---
TOPIC_FEATURES = os.getenv("TOPIC_FEATURES", "panoptyx.shipping.features_1m_upsert.v1")
TOPIC_PREDICTIONS = os.getenv("TOPIC_PREDICTIONS", "panoptyx.shipping.predictions.v1")
TOPIC_ACTIONS = os.getenv("TOPIC_ACTIONS", "panoptyx.shipping.actions.v1")

GROUP_ID = os.getenv("PREDICTOR_GROUP_ID", "panoptyx.shipping.predictor.v1")
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")

# Action gating
ACTION_RATE_LIMIT_SEC = int(os.getenv("ACTION_RATE_LIMIT_SEC", "0"))  # 0 disables
SLA_ACTION_THRESHOLD = float(os.getenv("SLA_ACTION_THRESHOLD", "0.25"))
PRESSURE_ACTION_THRESHOLD = float(os.getenv("PRESSURE_ACTION_THRESHOLD", "1.0"))

feature_deser = make_feature_deserializer()

_last_action_ms: Dict[str, int] = {}


def _kafka_common_conf() -> Dict[str, Any]:
    # Use v4 + all dns IPs to reduce “network is unreachable” / ipv6 weirdness on some networks.
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
        "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISMS", "PLAIN"),
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "broker.address.family": "v4",
        "client.dns.lookup": "use_all_dns_ips",
    }


def _sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def _unwrap(x: Any) -> Any:
    # Handle Avro-union-ish JSON like {"long": 6} / {"string": "L1|US-NY"}
    if isinstance(x, dict) and len(x) == 1:
        return next(iter(x.values()))
    return x


def _safe_float(x: Any, default: float = 0.0) -> float:
    try:
        x = _unwrap(x)
        if x is None:
            return default
        return float(x)
    except Exception:
        return default


def _safe_int(x: Any, default: int = 0) -> int:
    try:
        x = _unwrap(x)
        if x is None:
            return default
        return int(x)
    except Exception:
        return default


def _extract_key(msg_key: Optional[bytes], feat: Dict[str, Any]) -> str:
    # Prefer Kafka message key if present
    if msg_key:
        try:
            return msg_key.decode("utf-8")
        except Exception:
            pass

    # Next try a "key" field in payload
    k = _unwrap(feat.get("key"))
    if k is not None:
        return str(k)

    # Fallback to lane_id|region
    lane = _unwrap(feat.get("lane_id"))
    region = _unwrap(feat.get("region"))
    if lane is not None and region is not None:
        return f"{lane}|{region}"

    return "unknown"


def _allow_action(key: Any, now_ms: int) -> bool:
    if ACTION_RATE_LIMIT_SEC <= 0:
        return True

    # CRITICAL: make key hashable
    if not isinstance(key, str):
        try:
            key = json.dumps(key, sort_keys=True)
        except Exception:
            key = str(key)

    last = _last_action_ms.get(key, 0)
    if now_ms - last >= ACTION_RATE_LIMIT_SEC * 1000:
        _last_action_ms[key] = now_ms
        return True
    return False


def _predict(feat: Dict[str, Any]) -> Dict[str, Any]:
    # Inputs
    eta_late_rate = _safe_float(feat.get("eta_late_rate_1m"), 0.0)
    pressure = _safe_float(feat.get("pressure_proxy"), 0.0)
    units_1m = _safe_int(feat.get("units_1m"), 0)
    orders_1m = _safe_int(feat.get("orders_1m"), 0)

    # Demo-safe monotone mapping → [0,1]
    p_sla = max(0.0, min(1.0, 0.15 + 0.85 * eta_late_rate + 0.10 * max(0.0, pressure - 1.0)))

    cap = _safe_float(feat.get("carrier_capacity_1h"), 1500.0)
    util_proxy = min(2.0, (float(units_1m) / max(1.0, cap)) * (1.0 + 0.5 * max(0.0, pressure - 1.0)))
    p_full = max(0.0, min(1.0, 0.10 + 0.60 * min(1.0, util_proxy) + 0.15 * eta_late_rate))

    return {
        "p_sla_breach": float(p_sla),
        "p_capacity_full": float(p_full),
        "pressure_proxy": float(pressure),
        "eta_late_rate_1m": float(eta_late_rate),
        "orders_1m": int(orders_1m),
        "units_1m": int(units_1m),
    }


def _decide_action(key: str, feat: Dict[str, Any], pred: Dict[str, Any], now_ms: int) -> Dict[str, Any]:
    lane_id = _unwrap(feat.get("lane_id"))
    region = _unwrap(feat.get("region"))
    window_end = _unwrap(feat.get("window_end"))

    p_sla = _safe_float(pred.get("p_sla_breach"), 0.0)
    pressure = _safe_float(pred.get("pressure_proxy"), 0.0)

    action = "HOLD"
    reason = []

    if p_sla >= SLA_ACTION_THRESHOLD:
        action = "REROUTE_FAST"
        reason.append(f"p_sla_breach>={SLA_ACTION_THRESHOLD:g}")
    elif pressure >= PRESSURE_ACTION_THRESHOLD:
        action = "SPLIT_LOAD"
        reason.append(f"pressure>={PRESSURE_ACTION_THRESHOLD:g}")

    if action != "HOLD" and not _allow_action(key, now_ms):
        action = "HOLD"
        reason = ["rate_limited"]

    action_id = _sha256_hex(
        json.dumps(
            {
                "key": key,
                "lane_id": lane_id,
                "region": region,
                "window_end": window_end,
                "action": action,
                "p_sla_breach": round(p_sla, 6),
                "pressure_proxy": round(pressure, 6),
            },
            sort_keys=True,
        )
    )

    return {
        "event_ts_ms": int(now_ms),
        "action_id": action_id,
        "key": key,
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

    cconf = _kafka_common_conf()
    cconf.update({"group.id": GROUP_ID, "auto.offset.reset": AUTO_OFFSET_RESET, "enable.auto.commit": True})
    consumer = Consumer(cconf)
    consumer.subscribe([TOPIC_FEATURES])

    producer = Producer(_kafka_common_conf())

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("CONSUMER ERROR:", msg.error())
            continue

        try:
            feat = feature_deser(msg.value(), TOPIC_FEATURES)
            if not isinstance(feat, dict) or not feat:
                continue

            key = _extract_key(msg.key(), feat)
            now_ms = int(time.time() * 1000)

            pred = _predict(feat)
            pred_out = {
                "event_ts_ms": now_ms,
                "key": key,
                "lane_id": _unwrap(feat.get("lane_id")),
                "region": _unwrap(feat.get("region")),
                "window_end": _unwrap(feat.get("window_end")),
                **pred,
                "source": "shipping_predictor",
            }

            producer.produce(
                TOPIC_PREDICTIONS,
                key=key.encode("utf-8"),
                value=json.dumps(pred_out).encode("utf-8"),
            )

            action_out = _decide_action(key, feat, pred, now_ms)
            producer.produce(
                TOPIC_ACTIONS,
                key=key.encode("utf-8"),
                value=json.dumps(action_out).encode("utf-8"),
            )

            producer.poll(0)

        except Exception as e:
            print("PREDICTOR ERROR:", repr(e))
            continue


if __name__ == "__main__":
    main()
